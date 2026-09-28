#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Services/ExportCflConfigHostedService.cs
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
using System.Text.Json;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.Data.Enums;

namespace DatabaseInstaller.Services;

public sealed class ExportCflConfigHostedService : IHostedService
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true
    };

    private readonly ILogger<ExportCflConfigHostedService> _logger;
    private readonly ConfigContext _configContext;
    private readonly CflConfigurationExporter _exporter;
    private readonly ExportCflConfigCommandConfiguration _configuration;

    public ExportCflConfigHostedService(
        ILogger<ExportCflConfigHostedService> logger,
        ConfigContext configContext,
        CflConfigurationExporter exporter,
        IOptions<ExportCflConfigCommandConfiguration> configuration)
    {
        _logger = logger;
        _configContext = configContext;
        _exporter = exporter;
        _configuration = configuration.Value;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        var versions = await _configContext.Locations
            .Where(location => location.VersionAction != LocationVersionActions.Delete)
            .Include(location => location.Jurisdiction)
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
            .Include(location => location.Devices)
                .ThenInclude(device => device.DeviceConfiguration)
                    .ThenInclude(configuration => configuration!.Product)
            .AsNoTracking()
            .AsSplitQuery()
            .ToListAsync(cancellationToken);

        var locations = versions
            .GroupBy(location => location.LocationIdentifier, StringComparer.OrdinalIgnoreCase)
            .Select(group => group
                .OrderByDescending(location => location.Start)
                .ThenByDescending(location => location.Id)
                .First())
            .OrderBy(location => location.LocationIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToList();

        if (!string.IsNullOrWhiteSpace(_configuration.Agency))
        {
            locations = locations
                .Where(location => string.Equals(
                    location.Jurisdiction?.Name?.Trim(),
                    _configuration.Agency.Trim(),
                    StringComparison.OrdinalIgnoreCase))
                .ToList();
        }

        var rows = _exporter.CreateRows(locations);
        var representedIdentifiers = rows
            .Select(row => row.SignalId)
            .Where(identifier => !string.IsNullOrWhiteSpace(identifier))
            .Select(identifier => identifier!)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var omittedLocationIdentifiers = locations
            .Where(location => !representedIdentifiers.Contains(location.LocationIdentifier))
            .Select(location => location.LocationIdentifier)
            .OrderBy(identifier => identifier, StringComparer.OrdinalIgnoreCase)
            .ToList();
        if (omittedLocationIdentifiers.Count > 0)
        {
            _logger.LogWarning(
                "Omitted {Count} locations because they do not have any detector rows to represent in the flattened CFL format: {LocationIdentifiers}.",
                omittedLocationIdentifiers.Count,
                string.Join(", ", omittedLocationIdentifiers));
        }

        var outputPath = Path.GetFullPath(_configuration.Output);
        var outputDirectory = Path.GetDirectoryName(outputPath);
        if (!string.IsNullOrWhiteSpace(outputDirectory))
        {
            Directory.CreateDirectory(outputDirectory);
        }

        await using var stream = new FileStream(
            outputPath,
            FileMode.Create,
            FileAccess.Write,
            FileShare.None,
            bufferSize: 65536,
            useAsync: true);
        await JsonSerializer.SerializeAsync<List<CflAtspmConfigurationRow>>(
            stream,
            rows,
            JsonOptions,
            cancellationToken);

        _logger.LogInformation(
            "Exported {RowCount} CFL configuration rows for {LocationCount} locations to {OutputPath}.",
            rows.Count,
            representedIdentifiers.Count,
            outputPath);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
