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
    int UpdateCount,
    int UnchangedCount,
    bool DryRun);

public sealed class ImportCflConfigHostedService : IHostedService
{
    private const string DefaultAreaName = "Default Area";
    private const string DefaultRegionName = "Default Region";
    private const string KafkaConfigurationName = "Kafka";
    private const string KafkaDevicePrefix = "KAFKA-";
    private const string ImportCreatedBy = "DatabaseInstaller.import-cfl-config";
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
        var rows = await LoadRowsAsync(cancellationToken);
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
            return new CflImportExecutionResult(0, 0, 0, 0, 0, _configuration.DryRun);
        }

        var pending = await BuildPendingWritesAsync(plan.Locations, mode, effectiveDate, cancellationToken);
        var insertCount = pending.Count(item => item.Kind == LocationWriteKind.Insert);
        var versionCount = pending.Count(item => item.Kind == LocationWriteKind.Version);
        var updateCount = pending.Count(item => item.Kind == LocationWriteKind.Update);
        var unchangedCount = plan.Locations.Count - pending.Count;
        var devicePreflight = await GetDevicePreflightAsync(plan.Locations, cancellationToken);

        _logger.LogInformation(
            "CFL import preflight: {InsertCount} new locations, {VersionCount} new versions, {UpdateCount} in-place updates, {UnchangedCount} existing or unchanged locations, {DeviceCount} new Kafka devices, Kafka configuration creation required: {CreateKafkaConfiguration}, physical controller synchronization required: {SynchronizeControllers}.",
            insertCount,
            versionCount,
            updateCount,
            unchangedCount,
            devicePreflight.MissingKafkaDeviceCount,
            !devicePreflight.KafkaConfigurationExists,
            devicePreflight.ControllerSynchronizationRequired);

        if (_configuration.DryRun)
        {
            _logger.LogInformation("Dry run complete. No database changes were made.");
            return new CflImportExecutionResult(
                plan.Locations.Count,
                insertCount,
                versionCount,
                updateCount,
                unchangedCount,
                true);
        }

        if (pending.Count == 0 &&
            devicePreflight.MissingKafkaDeviceCount == 0 &&
            devicePreflight.KafkaConfigurationExists &&
            !devicePreflight.ControllerSynchronizationRequired)
        {
            _logger.LogInformation("The target database is already up to date for the selected import mode.");
            return new CflImportExecutionResult(
                plan.Locations.Count,
                insertCount,
                versionCount,
                updateCount,
                unchangedCount,
                false);
        }

        await WritePendingLocationsAsync(pending, plan.Locations, cancellationToken);
        _logger.LogInformation(
            "CFL configuration import completed: added {InsertCount} locations, created {VersionCount} location versions, and updated {UpdateCount} locations in place.",
            insertCount,
            versionCount,
            updateCount);

        return new CflImportExecutionResult(
            plan.Locations.Count,
            insertCount,
            versionCount,
            updateCount,
            unchangedCount,
            false);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private async Task<List<CflAtspmConfigurationRow>> LoadRowsAsync(CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(_configuration.File))
        {
            return await DownloadRowsAsync(cancellationToken);
        }

        var filePath = Path.GetFullPath(_configuration.File);
        if (!File.Exists(filePath))
        {
            throw new FileNotFoundException("The CFL configuration JSON file was not found.", filePath);
        }

        _logger.LogInformation("Reading CFL configuration from {FilePath}.", filePath);
        await using var stream = new FileStream(
            filePath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            bufferSize: 65536,
            useAsync: true);
        return await DeserializeRowsAsync(stream, filePath, cancellationToken);
    }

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
        return await DeserializeRowsAsync(stream, endpoint.ToString(), cancellationToken);
    }

    private async Task<List<CflAtspmConfigurationRow>> DeserializeRowsAsync(
        Stream stream,
        string source,
        CancellationToken cancellationToken)
    {
        var rows = await JsonSerializer.DeserializeAsync<List<CflAtspmConfigurationRow>>(
            stream,
            JsonOptions,
            cancellationToken);

        if (rows is null)
        {
            throw new InvalidOperationException("The CFL configuration response was not a JSON array.");
        }

        _logger.LogInformation("Loaded {Count} CFL configuration rows from {Source}.", rows.Count, source);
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
            .Include(location => location.Region)
            .Include(location => location.Areas)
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
                pending.Add(new PendingLocationWrite(mappedLocation, null, LocationWriteKind.Insert));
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
                pending.Add(new PendingLocationWrite(mappedLocation, null, LocationWriteKind.Insert));
                continue;
            }

            if (mappedLocation.HasIncompleteConfiguration)
            {
                _logger.LogWarning(
                    "Preserving existing configuration for {LocationIdentifier} because the CFL approach/detector configuration is incomplete. Missing Kafka devices will still be provisioned.",
                    mappedLocation.Location.LocationIdentifier);
                continue;
            }

            if (CflConfigurationMapper.AreEquivalent(mappedLocation, latest))
            {
                continue;
            }

            PreserveDetectorConfiguration(mappedLocation.Location, latest);
            if (mode == ImportMode.Update)
            {
                pending.Add(new PendingLocationWrite(mappedLocation, latest, LocationWriteKind.Update));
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

            pending.Add(new PendingLocationWrite(mappedLocation, latest, LocationWriteKind.Version));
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
                Protocol = TransportProtocols.Kafka,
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
        else
        {
            kafkaConfiguration.Protocol = TransportProtocols.Kafka;
        }

        var controllerConfigurations = await EnsureControllerConfigurationsAsync(
            mappedLocations,
            cancellationToken);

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
        var requiredDetectionTypes = pending
            .SelectMany(item => item.MappedLocation.Location.Approaches)
            .SelectMany(approach => approach.Detectors)
            .SelectMany(detector => detector.DetectionTypes)
            .Select(detectionType => detectionType.Id)
            .Append(DetectionTypes.B)
            .Distinct()
            .OrderBy(detectionType => detectionType)
            .ToList();
        var missingDetectionTypes = requiredDetectionTypes
            .Where(detectionType => !detectionTypesById.ContainsKey(detectionType))
            .ToList();
        if (missingDetectionTypes.Count > 0)
        {
            throw new InvalidOperationException(
                $"Required detector detection types are missing ({string.Join(", ", missingDetectionTypes)}). Run the DatabaseInstaller update command before importing CFL configuration.");
        }

        var devicesToMove = new List<Device>();
        var existingLocationIds = pending
            .Where(item => item.Kind == LocationWriteKind.Version)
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

            if (item.Kind == LocationWriteKind.Update)
            {
                ApplyLocationUpdate(item.ExistingLocation!, location);
            }
            else
            {
                _configContext.Locations.Add(location);
            }
        }

        await _configContext.SaveChangesAsync(cancellationToken);

        foreach (var item in pending.Where(item => item.Kind == LocationWriteKind.Version))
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
                    matchingDevice.DeviceConfigurationId = kafkaConfiguration.Id;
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

        var controllerLocationIdentifiers = mappedLocations
            .Where(location => location.ControllerConfiguration is not null)
            .Select(location => location.Location.LocationIdentifier)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var expectedControllerDeviceIdentifiers = controllerLocationIdentifiers
            .Select(BuildControllerDeviceIdentifier)
            .Select(identifier => identifier.ToUpperInvariant())
            .ToHashSet(StringComparer.Ordinal);
        var existingControllerDevices = await _configContext.Devices
            .Where(device => expectedControllerDeviceIdentifiers.Contains(device.DeviceIdentifier.ToUpper()))
            .ToListAsync(cancellationToken);
        var controllerDevicesByIdentifier = existingControllerDevices
            .GroupBy(device => device.DeviceIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(group => group.Key, group => group.ToList(), StringComparer.OrdinalIgnoreCase);

        var newControllerDeviceCount = 0;
        foreach (var mappedLocation in mappedLocations.Where(location => location.ControllerConfiguration is not null))
        {
            var locationIdentifier = mappedLocation.Location.LocationIdentifier;
            var controllerMetadata = mappedLocation.ControllerConfiguration!;
            if (!targetLocationsByIdentifier.TryGetValue(locationIdentifier, out var targetLocation))
            {
                throw new InvalidOperationException(
                    $"The target location for physical controller device {locationIdentifier} could not be resolved.");
            }

            var controllerConfiguration = controllerConfigurations[BuildControllerKey(controllerMetadata)];
            var deviceIdentifier = BuildControllerDeviceIdentifier(locationIdentifier);
            if (controllerDevicesByIdentifier.TryGetValue(deviceIdentifier, out var matchingDevices))
            {
                if (matchingDevices.Count > 1)
                {
                    _logger.LogWarning(
                        "Found {Count} existing physical controller devices with identifier {DeviceIdentifier}; all were updated and no additional device was created.",
                        matchingDevices.Count,
                        deviceIdentifier);
                }

                foreach (var matchingDevice in matchingDevices)
                {
                    matchingDevice.LocationId = targetLocation.Id;
                    matchingDevice.DeviceConfigurationId = controllerConfiguration.Id;
                    matchingDevice.LoggingEnabled = false;
                }

                continue;
            }

            _configContext.Devices.Add(new Device
            {
                DeviceIdentifier = deviceIdentifier,
                DeviceProperties = new Dictionary<string, object>(),
                LoggingEnabled = false,
                Ipaddress = "0.0.0.0",
                DeviceStatus = DeviceStatus.Active,
                DeviceType = DeviceTypes.SignalController,
                Notes = "Created by the CFL configuration importer from controller inventory metadata.",
                LocationId = targetLocation.Id,
                DeviceConfigurationId = controllerConfiguration.Id,
                CreatedBy = ImportCreatedBy
            });
            newControllerDeviceCount++;
        }

        await _configContext.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);

        _logger.LogInformation(
            "Ensured Kafka and physical controller devices for imported signals; created {KafkaDeviceCount} Kafka devices and {ControllerDeviceCount} physical controller devices.",
            newDeviceCount,
            newControllerDeviceCount);
    }

    private async Task<Dictionary<ControllerKey, DeviceConfiguration>> EnsureControllerConfigurationsAsync(
        IEnumerable<CflMappedLocation> mappedLocations,
        CancellationToken cancellationToken)
    {
        var requiredMetadata = mappedLocations
            .Select(location => location.ControllerConfiguration)
            .Where(configuration => configuration is not null)
            .Select(configuration => configuration!)
            .GroupBy(BuildControllerKey)
            .Select(group => group.First())
            .ToList();
        var result = new Dictionary<ControllerKey, DeviceConfiguration>();
        if (requiredMetadata.Count == 0)
        {
            return result;
        }

        var products = await _configContext.Products.ToListAsync(cancellationToken);
        var configurations = await _configContext.DeviceConfigurations
            .Include(configuration => configuration.Product)
            .ToListAsync(cancellationToken);

        foreach (var metadata in requiredMetadata)
        {
            var key = BuildControllerKey(metadata);
            var product = products.FirstOrDefault(candidate =>
                string.Equals(candidate.Manufacturer?.Trim(), metadata.Manufacturer, StringComparison.OrdinalIgnoreCase) &&
                string.Equals(candidate.Model?.Trim(), metadata.Model, StringComparison.OrdinalIgnoreCase));
            if (product is null)
            {
                product = new Product
                {
                    Manufacturer = metadata.Manufacturer,
                    Model = metadata.Model,
                    Notes = "Created by the CFL configuration importer from controller inventory metadata.",
                    CreatedBy = ImportCreatedBy
                };
                _configContext.Products.Add(product);
                products.Add(product);
            }

            var configuration = configurations.FirstOrDefault(candidate =>
                candidate.Product is not null &&
                string.Equals(candidate.Product.Manufacturer?.Trim(), metadata.Manufacturer, StringComparison.OrdinalIgnoreCase) &&
                string.Equals(candidate.Product.Model?.Trim(), metadata.Model, StringComparison.OrdinalIgnoreCase) &&
                string.Equals(candidate.Description?.Trim(), metadata.Firmware, StringComparison.OrdinalIgnoreCase));
            if (configuration is null)
            {
                configuration = new DeviceConfiguration
                {
                    Description = metadata.Firmware,
                    Notes = "Controller firmware imported from CFL controller inventory metadata.",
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
                    Product = product,
                    CreatedBy = ImportCreatedBy
                };
                _configContext.DeviceConfigurations.Add(configuration);
                configurations.Add(configuration);
            }

            result.Add(key, configuration);
        }

        return result;
    }

    private async Task<DevicePreflight> GetDevicePreflightAsync(
        IEnumerable<CflMappedLocation> mappedLocations,
        CancellationToken cancellationToken)
    {
        var mapped = mappedLocations.ToList();
        var expectedDeviceIdentifiers = mapped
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
                configuration => configuration.Description.ToUpper() == KafkaConfigurationName.ToUpper() &&
                                 configuration.Protocol == TransportProtocols.Kafka,
                cancellationToken);

        var physicalControllers = mapped
            .Where(location => location.ControllerConfiguration is not null)
            .ToList();
        var controllerSynchronizationRequired = false;
        if (physicalControllers.Count > 0)
        {
            var products = await _configContext.Products.ToListAsync(cancellationToken);
            var configurations = await _configContext.DeviceConfigurations
                .Include(configuration => configuration.Product)
                .ToListAsync(cancellationToken);
            var expectedControllerIdentifiers = physicalControllers
                .Select(location => BuildControllerDeviceIdentifier(location.Location.LocationIdentifier).ToUpperInvariant())
                .ToHashSet(StringComparer.Ordinal);
            var devices = await _configContext.Devices
                .Where(device => expectedControllerIdentifiers.Contains(device.DeviceIdentifier.ToUpper()))
                .ToListAsync(cancellationToken);

            foreach (var mappedLocation in physicalControllers)
            {
                var metadata = mappedLocation.ControllerConfiguration!;
                var product = products.FirstOrDefault(candidate =>
                    string.Equals(candidate.Manufacturer?.Trim(), metadata.Manufacturer, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(candidate.Model?.Trim(), metadata.Model, StringComparison.OrdinalIgnoreCase));
                var configuration = configurations.FirstOrDefault(candidate =>
                    candidate.Product is not null &&
                    string.Equals(candidate.Product.Manufacturer?.Trim(), metadata.Manufacturer, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(candidate.Product.Model?.Trim(), metadata.Model, StringComparison.OrdinalIgnoreCase) &&
                    string.Equals(candidate.Description?.Trim(), metadata.Firmware, StringComparison.OrdinalIgnoreCase));
                var deviceIdentifier = BuildControllerDeviceIdentifier(mappedLocation.Location.LocationIdentifier);
                var device = devices.FirstOrDefault(candidate =>
                    string.Equals(candidate.DeviceIdentifier, deviceIdentifier, StringComparison.OrdinalIgnoreCase));

                if (product is null || configuration is null || device is null ||
                    device.DeviceConfigurationId != configuration.Id || device.LoggingEnabled)
                {
                    controllerSynchronizationRequired = true;
                    break;
                }
            }
        }

        return new DevicePreflight(
            expectedDeviceIdentifiers.Count(identifier => !existingDeviceIdentifierSet.Contains(identifier)),
            configurationExists,
            controllerSynchronizationRequired);
    }

    private static string BuildKafkaDeviceIdentifier(string locationIdentifier) =>
        $"{KafkaDevicePrefix}{locationIdentifier}";

    private static string BuildControllerDeviceIdentifier(string locationIdentifier) =>
        locationIdentifier;

    private static ControllerKey BuildControllerKey(CflControllerConfiguration configuration) => new(
        configuration.Manufacturer.Trim().ToUpperInvariant(),
        configuration.Model.Trim().ToUpperInvariant(),
        configuration.Firmware.Trim().ToUpperInvariant());

    private void ApplyLocationUpdate(Location target, Location source)
    {
        target.LocationIdentifier = source.LocationIdentifier;
        target.PrimaryName = source.PrimaryName;
        target.SecondaryName = source.SecondaryName;
        target.Latitude = source.Latitude;
        target.Longitude = source.Longitude;
        target.ChartEnabled = source.ChartEnabled;
        target.Note = source.Note;
        target.PedsAre1to1 = source.PedsAre1to1;
        target.LocationTypeId = source.LocationTypeId;
        target.Jurisdiction = source.Jurisdiction;
        target.Region = source.Region;
        target.Areas.Clear();
        foreach (var area in source.Areas)
        {
            target.Areas.Add(area);
        }

        target.Modified = DateTimeOffset.UtcNow;
        target.ModifiedBy = ImportCreatedBy;
        SynchronizeApproaches(target, source.Approaches);
    }

    private void SynchronizeApproaches(Location target, IEnumerable<Approach> mappedApproaches)
    {
        var remainingApproaches = target.Approaches.ToList();
        foreach (var mappedApproach in mappedApproaches)
        {
            var mappedIsPedestrianConfiguration = IsPedestrianConfiguration(mappedApproach);
            var matchingApproach = remainingApproaches.FirstOrDefault(candidate =>
                candidate.DirectionTypeId == mappedApproach.DirectionTypeId &&
                candidate.ProtectedPhaseNumber == mappedApproach.ProtectedPhaseNumber &&
                candidate.IsProtectedPhaseOverlap == mappedApproach.IsProtectedPhaseOverlap &&
                IsPedestrianConfiguration(candidate) == mappedIsPedestrianConfiguration &&
                (!mappedIsPedestrianConfiguration ||
                 candidate.PedestrianPhaseNumber == mappedApproach.PedestrianPhaseNumber));
            if (matchingApproach is null)
            {
                mappedApproach.Location = target;
                target.Approaches.Add(mappedApproach);
                continue;
            }

            remainingApproaches.Remove(matchingApproach);
            matchingApproach.Description = mappedApproach.Description;
            matchingApproach.Mph = mappedApproach.Mph;
            matchingApproach.ProtectedPhaseNumber = mappedApproach.ProtectedPhaseNumber;
            matchingApproach.IsProtectedPhaseOverlap = mappedApproach.IsProtectedPhaseOverlap;
            matchingApproach.PermissivePhaseNumber = mappedApproach.PermissivePhaseNumber;
            matchingApproach.IsPermissivePhaseOverlap = mappedApproach.IsPermissivePhaseOverlap;
            matchingApproach.PedestrianPhaseNumber = mappedApproach.PedestrianPhaseNumber;
            matchingApproach.IsPedestrianPhaseOverlap = mappedApproach.IsPedestrianPhaseOverlap;
            matchingApproach.DirectionTypeId = mappedApproach.DirectionTypeId;
            matchingApproach.Modified = DateTimeOffset.UtcNow;
            matchingApproach.ModifiedBy = ImportCreatedBy;
            SynchronizeDetectors(matchingApproach, mappedApproach.Detectors);
        }

        foreach (var removedApproach in remainingApproaches)
        {
            target.Approaches.Remove(removedApproach);
            _configContext.Approaches.Remove(removedApproach);
        }
    }

    private static bool IsPedestrianConfiguration(Approach approach) =>
        approach.Detectors.Count == 0 &&
        approach.PedestrianPhaseNumber.HasValue &&
        approach.Description?.Contains(" PED ONLY ", StringComparison.Ordinal) == true;

    private void SynchronizeDetectors(Approach target, IEnumerable<Detector> mappedDetectors)
    {
        var remainingDetectors = target.Detectors.ToList();
        foreach (var mappedDetector in mappedDetectors)
        {
            var matchingDetector = remainingDetectors.FirstOrDefault(candidate =>
                string.Equals(
                    candidate.DectectorIdentifier,
                    mappedDetector.DectectorIdentifier,
                    StringComparison.OrdinalIgnoreCase));
            matchingDetector ??= remainingDetectors.Count(candidate =>
                    candidate.DetectorChannel == mappedDetector.DetectorChannel) == 1
                ? remainingDetectors.Single(candidate =>
                    candidate.DetectorChannel == mappedDetector.DetectorChannel)
                : null;

            if (matchingDetector is null)
            {
                mappedDetector.Approach = target;
                target.Detectors.Add(mappedDetector);
                continue;
            }

            remainingDetectors.Remove(matchingDetector);
            matchingDetector.DectectorIdentifier = mappedDetector.DectectorIdentifier;
            matchingDetector.DetectorChannel = mappedDetector.DetectorChannel;
            matchingDetector.DistanceFromStopBar = mappedDetector.DistanceFromStopBar;
            matchingDetector.MinSpeedFilter = mappedDetector.MinSpeedFilter;
            matchingDetector.DateAdded = mappedDetector.DateAdded;
            matchingDetector.LaneNumber = mappedDetector.LaneNumber;
            matchingDetector.MovementType = mappedDetector.MovementType;
            matchingDetector.LaneType = mappedDetector.LaneType;
            matchingDetector.DetectionHardware = mappedDetector.DetectionHardware;
            matchingDetector.DecisionPoint = mappedDetector.DecisionPoint;
            matchingDetector.MovementDelay = mappedDetector.MovementDelay;
            matchingDetector.LatencyCorrection = mappedDetector.LatencyCorrection;
            matchingDetector.Modified = DateTimeOffset.UtcNow;
            matchingDetector.ModifiedBy = ImportCreatedBy;
            matchingDetector.DetectionTypes.Clear();
            foreach (var detectionType in mappedDetector.DetectionTypes)
            {
                matchingDetector.DetectionTypes.Add(detectionType);
            }
        }

        foreach (var removedDetector in remainingDetectors)
        {
            target.Detectors.Remove(removedDetector);
            _configContext.Detectors.Remove(removedDetector);
        }
    }

    private static void PreserveDetectorConfiguration(Location mapped, Location existing)
    {
        var existingDetectors = existing.Approaches
            .SelectMany(approach => approach.Detectors)
            .Where(detector => !string.IsNullOrWhiteSpace(detector.DectectorIdentifier))
            .GroupBy(detector => detector.DectectorIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(group => group.Key, group => group.First(), StringComparer.OrdinalIgnoreCase);
        var existingDetectorsByChannel = existing.Approaches
            .SelectMany(approach => approach.Detectors)
            .GroupBy(detector => detector.DetectorChannel)
            .Where(group => group.Count() == 1)
            .ToDictionary(group => group.Key, group => group.Single());

        foreach (var detector in mapped.Approaches.SelectMany(approach => approach.Detectors))
        {
            if (!existingDetectors.TryGetValue(detector.DectectorIdentifier, out var existingDetector) &&
                !existingDetectorsByChannel.TryGetValue(detector.DetectorChannel, out existingDetector))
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
                if (CflConfigurationMapper.IsImporterManagedDetectionType(detectionType.Id) ||
                    detector.DetectionTypes.Any(mappedType => mappedType.Id == detectionType.Id))
                {
                    continue;
                }

                detector.DetectionTypes.Add(new DetectionType { Id = detectionType.Id });
            }
        }
    }

    private static ImportMode ParseMode(string? value) => value?.Trim().ToLowerInvariant() switch
    {
        "insert-only" => ImportMode.InsertOnly,
        "version" => ImportMode.Version,
        "update" => ImportMode.Update,
        _ => throw new InvalidOperationException("--mode must be 'insert-only', 'version', or 'update'.")
    };

    private enum ImportMode
    {
        InsertOnly,
        Version,
        Update
    }

    private enum LocationWriteKind
    {
        Insert,
        Version,
        Update
    }

    private sealed record PendingLocationWrite(
        CflMappedLocation MappedLocation,
        Location? ExistingLocation,
        LocationWriteKind Kind);

    private readonly record struct ControllerKey(
        string Manufacturer,
        string Model,
        string Firmware);

    private sealed record DevicePreflight(
        int MissingKafkaDeviceCount,
        bool KafkaConfigurationExists,
        bool ControllerSynchronizationRequired);
}
