#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Services/ImportCflConfigHostedService.cs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#endregion

using DatabaseInstaller.Commands;
using DatabaseInstaller.Models;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Net.Http.Headers;
using System.Text.Json;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models;

namespace DatabaseInstaller.Services;

public sealed record CflImportExecutionResult(
    int ValidLocationCount,
    int InsertCount,
    int VersionCount,
    int UnchangedCount,
    bool DryRun);

public sealed class ImportCflConfigHostedService : IHostedService
{
    private const string DefaultAreaName = "Default Area";
    private const string DefaultRegionName = "Default Region";
    private const string KafkaConfigurationName = "Kafka";
    private const string KafkaDevicePrefix = "KAFKA-";
    private const int MaximumLoggedIssues = 200;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    private readonly ILogger<ImportCflConfigHostedService> _logger;
    private readonly ConfigContext _configContext;
    private readonly CflConfigurationMapper _mapper;
    private readonly ImportCflConfigCommandConfiguration _configuration;

    public ImportCflConfigHostedService(
        ILogger<ImportCflConfigHostedService> logger,
        ConfigContext configContext,
        CflConfigurationMapper mapper,
        IOptions<ImportCflConfigCommandConfiguration> configuration)
    {
        _logger = logger;
        _configContext = configContext;
        _mapper = mapper;
        _configuration = configuration.Value;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var rows = await DownloadRowsAsync(cancellationToken);
        await ImportRowsAsync(rows, cancellationToken);
    }

    public async Task<CflImportExecutionResult> ImportRowsAsync(
        IEnumerable<CflAtspmConfigurationRow> sourceRows,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sourceRows);

        var mode = ParseMode(_configuration.Mode);
        var effectiveDate = _configuration.EffectiveDate ?? DateTime.UtcNow;
        var rows = sourceRows.ToList();

        if (!string.IsNullOrWhiteSpace(_configuration.Agency))
        {
            rows = rows
                .Where(row => string.Equals(
                    row.OperatingAgency?.Trim(),
                    _configuration.Agency.Trim(),
                    StringComparison.OrdinalIgnoreCase))
                .ToList();
            _logger.LogInformation(
                "Filtered the CFL feed to {Count} rows for operating agency {Agency}.",
                rows.Count,
                _configuration.Agency);
        }

        var plan = _mapper.Map(rows, effectiveDate);
        LogValidationResults(plan);

        if (_configuration.Strict && plan.Issues.Any(issue => issue.Severity == CflImportIssueSeverity.Error))
        {
            throw new InvalidOperationException(
                "The CFL configuration contains validation errors and --strict was specified. No database changes were made.");
        }

        if (plan.Locations.Count == 0)
        {
            _logger.LogWarning("No valid CFL locations were available to import.");
            return new CflImportExecutionResult(0, 0, 0, 0, _configuration.DryRun);
        }

        var pending = await BuildPendingWritesAsync(plan.Locations, mode, effectiveDate, cancellationToken);
        var insertCount = pending.Count(item => item.ExistingLocation is null);
        var versionCount = pending.Count - insertCount;
        var unchangedCount = plan.Locations.Count - pending.Count;
        var kafkaPreflight = await GetKafkaPreflightAsync(plan.Locations, cancellationToken);

        _logger.LogInformation(
            "CFL import preflight: {InsertCount} new locations, {VersionCount} new versions, {UnchangedCount} existing or unchanged locations, {DeviceCount} new Kafka devices, Kafka configuration creation required: {CreateKafkaConfiguration}.",
            insertCount,
            versionCount,
            unchangedCount,
            kafkaPreflight.MissingDeviceCount,
            !kafkaPreflight.ConfigurationExists);

        if (_configuration.DryRun)
        {
            _logger.LogInformation("Dry run complete. No database changes were made.");
            return new CflImportExecutionResult(
                plan.Locations.Count,
                insertCount,
                versionCount,
                unchangedCount,
                true);
        }

        if (pending.Count == 0 &&
            kafkaPreflight.MissingDeviceCount == 0 &&
            kafkaPreflight.ConfigurationExists)
        {
            _logger.LogInformation("The target database is already up to date for the selected import mode.");
            return new CflImportExecutionResult(
                plan.Locations.Count,
                insertCount,
                versionCount,
                unchangedCount,
                false);
        }

        await WritePendingLocationsAsync(pending, plan.Locations, cancellationToken);
        _logger.LogInformation(
            "CFL configuration import completed: added {InsertCount} locations and {VersionCount} location versions.",
            insertCount,
            versionCount);

        return new CflImportExecutionResult(
            plan.Locations.Count,
            insertCount,
            versionCount,
            unchangedCount,
            false);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private async Task<List<CflAtspmConfigurationRow>> DownloadRowsAsync(CancellationToken cancellationToken)
    {
        if (!Uri.TryCreate(_configuration.Url, UriKind.Absolute, out var endpoint) ||
            (endpoint.Scheme != Uri.UriSchemeHttp && endpoint.Scheme != Uri.UriSchemeHttps))
        {
            throw new InvalidOperationException("--url must be an absolute HTTP or HTTPS URL.");
        }

        using var client = new HttpClient
        {
            Timeout = TimeSpan.FromMinutes(2)
        };
        client.DefaultRequestHeaders.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));

        _logger.LogInformation("Downloading CFL configuration from {Url}.", endpoint);
        using var response = await client.GetAsync(
            endpoint,
            HttpCompletionOption.ResponseHeadersRead,
            cancellationToken);

        if (!response.IsSuccessStatusCode)
        {
            var content = await response.Content.ReadAsStringAsync(cancellationToken);
            var preview = content.Length <= 500 ? content : $"{content[..500]}...";
            throw new HttpRequestException(
                $"CFL configuration request failed with status {(int)response.StatusCode}: {preview}");
        }

        await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
        var rows = await JsonSerializer.DeserializeAsync<List<CflAtspmConfigurationRow>>(
            stream,
            JsonOptions,
            cancellationToken);

        if (rows is null)
        {
            throw new InvalidOperationException("The CFL configuration response was not a JSON array.");
        }

        _logger.LogInformation("Downloaded {Count} CFL configuration rows.", rows.Count);
        return rows;
    }

    private void LogValidationResults(CflImportPlan plan)
    {
        foreach (var issue in plan.Issues.Take(MaximumLoggedIssues))
        {
            var signal = string.IsNullOrWhiteSpace(issue.SignalId) ? "feed" : issue.SignalId;
            if (issue.Severity == CflImportIssueSeverity.Error)
            {
                _logger.LogError(
                    "CFL validation {Code} for {Signal}: {Message}",
                    issue.Code,
                    signal,
                    issue.Message);
            }
            else
            {
                _logger.LogWarning(
                    "CFL validation {Code} for {Signal}: {Message}",
                    issue.Code,
                    signal,
                    issue.Message);
            }
        }

        if (plan.Issues.Count > MaximumLoggedIssues)
        {
            _logger.LogWarning(
                "Suppressed {Count} additional CFL validation messages.",
                plan.Issues.Count - MaximumLoggedIssues);
        }

        _logger.LogInformation(
            "CFL mapping produced {LocationCount} locations from {DistinctRows} distinct rows; {SkippedRows} duplicate or invalid rows were skipped. Validation reported {ErrorCount} errors and {WarningCount} warnings.",
            plan.Locations.Count,
            plan.DistinctRowCount,
            plan.SkippedRowCount,
            plan.Issues.Count(issue => issue.Severity == CflImportIssueSeverity.Error),
            plan.Issues.Count(issue => issue.Severity == CflImportIssueSeverity.Warning));
    }

    private async Task<List<PendingLocationWrite>> BuildPendingWritesAsync(
        IEnumerable<CflMappedLocation> mappedLocations,
        ImportMode mode,
        DateTime effectiveDate,
        CancellationToken cancellationToken)
    {
        var mapped = mappedLocations.ToList();
        var requestedIdentifiers = mapped
            .Select(item => item.Location.LocationIdentifier.ToUpperInvariant())
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        var existingVersions = await _configContext.Locations
            .Where(location => requestedIdentifiers.Contains(location.LocationIdentifier.ToUpper()))
            .Include(location => location.Jurisdiction)
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
                    .ThenInclude(detector => detector.DetectionTypes)
            .AsSplitQuery()
            .ToListAsync(cancellationToken);

        var existingByIdentifier = existingVersions
            .GroupBy(location => location.LocationIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(group => group.Key, group => group.ToList(), StringComparer.OrdinalIgnoreCase);

        var pending = new List<PendingLocationWrite>();
        foreach (var mappedLocation in mapped)
        {
            if (!existingByIdentifier.TryGetValue(
                    mappedLocation.Location.LocationIdentifier,
                    out var versions) ||
                versions.Count == 0)
            {
                pending.Add(new PendingLocationWrite(mappedLocation, null));
                continue;
            }

            if (mode == ImportMode.InsertOnly)
            {
                continue;
            }

            var latest = versions
                .Where(location => location.VersionAction != LocationVersionActions.Delete)
                .OrderByDescending(location => location.Start)
                .ThenByDescending(location => location.Id)
                .FirstOrDefault();

            if (latest is null)
            {
                pending.Add(new PendingLocationWrite(mappedLocation, null));
                continue;
            }

            if (CflConfigurationMapper.AreEquivalent(mappedLocation, latest))
            {
                continue;
            }

            mappedLocation.Location.VersionAction = LocationVersionActions.NewVersion;
            if (mappedLocation.Location.Start <= latest.Start)
            {
                mappedLocation.Location.Start = latest.Start.AddTicks(1);
                _logger.LogWarning(
                    "Adjusted effective date for {LocationIdentifier} from {EffectiveDate} to {AdjustedDate} so the new version sorts after the current version.",
                    mappedLocation.Location.LocationIdentifier,
                    effectiveDate,
                    mappedLocation.Location.Start);
            }

            PreserveDetectorConfiguration(mappedLocation.Location, latest);
            pending.Add(new PendingLocationWrite(mappedLocation, latest));
        }

        return pending;
    }

    private async Task WritePendingLocationsAsync(
        List<PendingLocationWrite> pending,
        IReadOnlyCollection<CflMappedLocation> mappedLocations,
        CancellationToken cancellationToken)
    {
        await using var transaction = await _configContext.Database.BeginTransactionAsync(cancellationToken);

        var kafkaConfiguration = await _configContext.DeviceConfigurations
            .FirstOrDefaultAsync(
                configuration => configuration.Description.ToUpper() == KafkaConfigurationName.ToUpper(),
                cancellationToken);
        if (kafkaConfiguration is null)
        {
            kafkaConfiguration = new DeviceConfiguration
            {
                Description = KafkaConfigurationName,
                Notes = "Shared configuration for Kafka-backed event logging.",
                Protocol = TransportProtocols.Unknown,
                Port = 0,
                Path = null,
                Query = [],
                ConnectionProperties = new Dictionary<string, object>(),
                ConnectionTimeout = 2000,
                OperationTimeout = 2000,
                LoggingOffset = 0,
                Decoders = [],
                UserName = null,
                Password = null,
                CreatedBy = "DatabaseInstaller.import-cfl-config"
            };
            _configContext.DeviceConfigurations.Add(kafkaConfiguration);
        }

        var defaultArea = await _configContext.Areas
            .FirstOrDefaultAsync(area => area.Name == DefaultAreaName, cancellationToken);
        if (defaultArea is null)
        {
            defaultArea = new Area { Name = DefaultAreaName };
            _configContext.Areas.Add(defaultArea);
        }

        var defaultRegion = await _configContext.Regions
            .FirstOrDefaultAsync(region => region.Description == DefaultRegionName, cancellationToken);
        if (defaultRegion is null)
        {
            defaultRegion = new Region { Description = DefaultRegionName };
            _configContext.Regions.Add(defaultRegion);
        }

        var jurisdictions = await _configContext.Jurisdictions.ToListAsync(cancellationToken);
        var jurisdictionsByName = jurisdictions
            .Where(jurisdiction => !string.IsNullOrWhiteSpace(jurisdiction.Name))
            .GroupBy(jurisdiction => jurisdiction.Name, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(group => group.Key, group => group.First(), StringComparer.OrdinalIgnoreCase);

        foreach (var jurisdictionName in pending
                     .Select(item => item.MappedLocation.JurisdictionName)
                     .Distinct(StringComparer.OrdinalIgnoreCase))
        {
            if (jurisdictionsByName.ContainsKey(jurisdictionName))
            {
                continue;
            }

            var jurisdiction = new Jurisdiction
            {
                Name = jurisdictionName,
                CountyParish = jurisdictionName
            };
            _configContext.Jurisdictions.Add(jurisdiction);
            jurisdictionsByName.Add(jurisdictionName, jurisdiction);
        }

        var detectionTypes = await _configContext.DetectionTypes.ToListAsync(cancellationToken);
        var detectionTypesById = detectionTypes.ToDictionary(type => type.Id);
        if (!detectionTypesById.ContainsKey(DetectionTypes.B))
        {
            throw new InvalidOperationException(
                "The Basic detector detection type is missing. Run the DatabaseInstaller update command before importing CFL configuration.");
        }

        var devicesToMove = new List<Device>();
        var existingLocationIds = pending
            .Where(item => item.ExistingLocation is not null)
            .Select(item => item.ExistingLocation!.Id)
            .ToList();
        if (existingLocationIds.Count > 0)
        {
            devicesToMove = await _configContext.Devices
                .Where(device => existingLocationIds.Contains(device.LocationId))
                .ToListAsync(cancellationToken);
        }

        foreach (var item in pending)
        {
            var location = item.MappedLocation.Location;
            location.Jurisdiction = jurisdictionsByName[item.MappedLocation.JurisdictionName];
            location.Region = defaultRegion;
            location.Areas.Add(defaultArea);

            foreach (var detector in location.Approaches.SelectMany(approach => approach.Detectors))
            {
                if (detector.DetectionTypes.Count == 0)
                {
                    detector.DetectionTypes.Add(detectionTypesById[DetectionTypes.B]);
                }
                else
                {
                    var requestedTypes = detector.DetectionTypes.Select(type => type.Id).Distinct().ToList();
                    detector.DetectionTypes.Clear();
                    foreach (var requestedType in requestedTypes)
                    {
                        if (detectionTypesById.TryGetValue(requestedType, out var detectionType))
                        {
                            detector.DetectionTypes.Add(detectionType);
                        }
                    }

                    if (detector.DetectionTypes.Count == 0)
                    {
                        detector.DetectionTypes.Add(detectionTypesById[DetectionTypes.B]);
                    }
                }
            }

            _configContext.Locations.Add(location);
        }

        await _configContext.SaveChangesAsync(cancellationToken);

        foreach (var item in pending.Where(item => item.ExistingLocation is not null))
        {
            foreach (var device in devicesToMove.Where(device => device.LocationId == item.ExistingLocation!.Id))
            {
                device.LocationId = item.MappedLocation.Location.Id;
            }
        }

        var locationIdentifiers = mappedLocations
            .Select(item => item.Location.LocationIdentifier)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var normalizedLocationIdentifiers = locationIdentifiers
            .Select(identifier => identifier.ToUpperInvariant())
            .ToHashSet(StringComparer.Ordinal);
        var targetLocations = await _configContext.Locations
            .Where(location => normalizedLocationIdentifiers.Contains(location.LocationIdentifier.ToUpper()))
            .ToListAsync(cancellationToken);
        var targetLocationsByIdentifier = targetLocations
            .Where(location => location.VersionAction != LocationVersionActions.Delete)
            .GroupBy(location => location.LocationIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(
                group => group.Key,
                group => group.OrderByDescending(location => location.Start).ThenByDescending(location => location.Id).First(),
                StringComparer.OrdinalIgnoreCase);

        var expectedDeviceIdentifiers = locationIdentifiers
            .Select(BuildKafkaDeviceIdentifier)
            .Select(identifier => identifier.ToUpperInvariant())
            .ToHashSet(StringComparer.Ordinal);
        var existingKafkaDevices = await _configContext.Devices
            .Where(device => expectedDeviceIdentifiers.Contains(device.DeviceIdentifier.ToUpper()))
            .ToListAsync(cancellationToken);
        var kafkaDevicesByIdentifier = existingKafkaDevices
            .GroupBy(device => device.DeviceIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(group => group.Key, group => group.ToList(), StringComparer.OrdinalIgnoreCase);

        var newDeviceCount = 0;
        foreach (var locationIdentifier in locationIdentifiers)
        {
            if (!targetLocationsByIdentifier.TryGetValue(locationIdentifier, out var targetLocation))
            {
                throw new InvalidOperationException(
                    $"The target location for Kafka device {locationIdentifier} could not be resolved.");
            }

            var deviceIdentifier = BuildKafkaDeviceIdentifier(locationIdentifier);
            if (kafkaDevicesByIdentifier.TryGetValue(deviceIdentifier, out var matchingDevices))
            {
                if (matchingDevices.Count > 1)
                {
                    _logger.LogWarning(
                        "Found {Count} existing devices with identifier {DeviceIdentifier}; all were moved to the latest location version and no additional device was created.",
                        matchingDevices.Count,
                        deviceIdentifier);
                }

                foreach (var matchingDevice in matchingDevices)
                {
                    matchingDevice.LocationId = targetLocation.Id;
                }

                continue;
            }

            _configContext.Devices.Add(new Device
            {
                DeviceIdentifier = deviceIdentifier,
                DeviceProperties = new Dictionary<string, object>(),
                LoggingEnabled = true,
                Ipaddress = "0.0.0.0",
                DeviceStatus = DeviceStatus.Active,
                DeviceType = DeviceTypes.SignalController,
                Notes = "Created by the CFL configuration importer for Kafka event logging.",
                LocationId = targetLocation.Id,
                DeviceConfigurationId = kafkaConfiguration.Id,
                CreatedBy = "DatabaseInstaller.import-cfl-config"
            });
            newDeviceCount++;
        }

        await _configContext.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);

        _logger.LogInformation(
            "Ensured one Kafka device identifier per imported signal; created {Count} new devices.",
            newDeviceCount);
    }

    private async Task<KafkaPreflight> GetKafkaPreflightAsync(
        IEnumerable<CflMappedLocation> mappedLocations,
        CancellationToken cancellationToken)
    {
        var expectedDeviceIdentifiers = mappedLocations
            .Select(location => BuildKafkaDeviceIdentifier(location.Location.LocationIdentifier))
            .Select(identifier => identifier.ToUpperInvariant())
            .ToHashSet(StringComparer.Ordinal);
        var existingDeviceIdentifiers = await _configContext.Devices
            .Where(device => expectedDeviceIdentifiers.Contains(device.DeviceIdentifier.ToUpper()))
            .Select(device => device.DeviceIdentifier)
            .ToListAsync(cancellationToken);
        var existingDeviceIdentifierSet = existingDeviceIdentifiers
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var configurationExists = await _configContext.DeviceConfigurations
            .AnyAsync(
                configuration => configuration.Description.ToUpper() == KafkaConfigurationName.ToUpper(),
                cancellationToken);

        return new KafkaPreflight(
            expectedDeviceIdentifiers.Count(identifier => !existingDeviceIdentifierSet.Contains(identifier)),
            configurationExists);
    }

    private static string BuildKafkaDeviceIdentifier(string locationIdentifier) =>
        $"{KafkaDevicePrefix}{locationIdentifier}";

    private static void PreserveDetectorConfiguration(Location mapped, Location existing)
    {
        var existingDetectors = existing.Approaches
            .SelectMany(approach => approach.Detectors)
            .Where(detector => !string.IsNullOrWhiteSpace(detector.DectectorIdentifier))
            .GroupBy(detector => detector.DectectorIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(group => group.Key, group => group.First(), StringComparer.OrdinalIgnoreCase);

        foreach (var detector in mapped.Approaches.SelectMany(approach => approach.Detectors))
        {
            if (!existingDetectors.TryGetValue(detector.DectectorIdentifier, out var existingDetector))
            {
                continue;
            }

            detector.DateAdded = existingDetector.DateAdded;
            detector.MinSpeedFilter = existingDetector.MinSpeedFilter;
            detector.DecisionPoint = existingDetector.DecisionPoint;
            detector.MovementDelay = existingDetector.MovementDelay;
            detector.LatencyCorrection = existingDetector.LatencyCorrection;
            if (detector.MovementType == MovementTypes.NA)
            {
                detector.MovementType = existingDetector.MovementType;
            }

            if (detector.DetectionHardware == DetectionHardwareTypes.NA)
            {
                detector.DetectionHardware = existingDetector.DetectionHardware;
            }

            foreach (var detectionType in existingDetector.DetectionTypes)
            {
                detector.DetectionTypes.Add(new DetectionType { Id = detectionType.Id });
            }
        }
    }

    private static ImportMode ParseMode(string? value) => value?.Trim().ToLowerInvariant() switch
    {
        "insert-only" => ImportMode.InsertOnly,
        "version" => ImportMode.Version,
        _ => throw new InvalidOperationException("--mode must be either 'insert-only' or 'version'.")
    };

    private enum ImportMode
    {
        InsertOnly,
        Version
    }

    private sealed record PendingLocationWrite(
        CflMappedLocation MappedLocation,
        Location? ExistingLocation);

    private sealed record KafkaPreflight(
        int MissingDeviceCount,
        bool ConfigurationExists);
}
