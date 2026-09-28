#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

namespace Utah.Udot.Atspm.Infrastructure.Services.HostedServices;

/// <summary>
/// Runs one finite Kafka segment-compaction pass and stops the command host.
/// </summary>
public sealed class KafkaEventCompactionHostedService(
    KafkaEventCompactor compactor,
    IHostApplicationLifetime lifetime,
    ILogger<KafkaEventCompactionHostedService> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        try
        {
            await compactor.CompactAsync(cancellationToken);
        }
        catch (Exception exception)
        {
            Environment.ExitCode = 1;
            logger.LogError(exception, "Kafka segment compaction failed.");
            throw;
        }
        finally
        {
            lifetime.StopApplication();
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
