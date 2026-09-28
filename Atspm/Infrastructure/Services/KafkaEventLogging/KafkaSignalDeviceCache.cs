#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.Data.Enums;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

/// <summary>
/// Periodically resolves Kafka keys to the stable pseudo-devices created by the CFL importer.
/// </summary>
public sealed class KafkaSignalDeviceCache : IKafkaSignalDeviceResolver
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly KafkaEventLoggingConfiguration _options;
    private readonly SemaphoreSlim _refreshLock = new(1, 1);
    private IReadOnlyDictionary<string, KafkaSignalDevice> _devices =
        new Dictionary<string, KafkaSignalDevice>(StringComparer.Ordinal);
    private DateTimeOffset _refreshAfterUtc = DateTimeOffset.MinValue;

    public KafkaSignalDeviceCache(
        IServiceScopeFactory scopeFactory,
        IOptions<KafkaEventLoggingConfiguration> options)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
    }

    public async ValueTask<KafkaSignalDevice?> FindAsync(string locationIdentifier, CancellationToken cancellationToken)
    {
        if (DateTimeOffset.UtcNow >= _refreshAfterUtc)
        {
            await RefreshAsync(cancellationToken);
        }

        return _devices.TryGetValue(locationIdentifier, out var device) ? device : null;
    }

    private async Task RefreshAsync(CancellationToken cancellationToken)
    {
        await _refreshLock.WaitAsync(cancellationToken);
        try
        {
            if (DateTimeOffset.UtcNow < _refreshAfterUtc)
            {
                return;
            }

            await using var scope = _scopeFactory.CreateAsyncScope();
            var context = scope.ServiceProvider.GetRequiredService<ConfigContext>();
            var candidates = await context.Devices
                .AsNoTracking()
                .Where(device =>
                    device.DeviceConfiguration != null &&
                    device.DeviceConfiguration.Protocol == TransportProtocols.Kafka &&
                    device.Location.VersionAction != LocationVersionActions.Delete)
                .Select(device => new
                {
                    device.Id,
                    device.LoggingEnabled,
                    device.DeviceStatus,
                    device.Location.LocationIdentifier,
                    device.Location.Start
                })
                .ToListAsync(cancellationToken);

            _devices = candidates
                .Where(candidate => !string.IsNullOrWhiteSpace(candidate.LocationIdentifier))
                .GroupBy(candidate => candidate.LocationIdentifier, StringComparer.Ordinal)
                .ToDictionary(
                    group => group.Key,
                    group =>
                    {
                        var candidate = group
                            .OrderByDescending(item => item.Start)
                            .ThenByDescending(item => item.Id)
                            .First();
                        return new KafkaSignalDevice(
                            candidate.LocationIdentifier,
                            candidate.Id,
                            candidate.LoggingEnabled && candidate.DeviceStatus == DeviceStatus.Active);
                    },
                    StringComparer.Ordinal);
            _refreshAfterUtc = DateTimeOffset.UtcNow.AddSeconds(_options.DeviceCacheRefreshSeconds);
        }
        finally
        {
            _refreshLock.Release();
        }
    }
}
