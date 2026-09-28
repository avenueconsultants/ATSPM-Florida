#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;
using System.Data;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models;
using Utah.Udot.Atspm.Data.Models.EventLogModels;
using Utah.Udot.ATSPM.Infrastructure.Workflows;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

/// <summary>
/// Finite, scheduler-driven merger for temporary Kafka segments.
/// </summary>
public sealed class KafkaEventCompactor(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaEventLoggingConfiguration> options,
    KafkaEventSegmentCodec codec,
    ILogger<KafkaEventCompactor> logger)
{
    private readonly KafkaEventLoggingConfiguration _options = options.Value;
    private readonly TimeZoneInfo _timeZone = TimeZoneInfo.FindSystemTimeZoneById(options.Value.TimeZone);

    public async Task CompactAsync(CancellationToken cancellationToken)
    {
        var stopwatch = Stopwatch.StartNew();
        await using var lockScope = scopeFactory.CreateAsyncScope();
        var lockContext = lockScope.ServiceProvider.GetRequiredService<EventLogContext>();
        EnsurePostgreSql(lockContext);
        await lockContext.Database.OpenConnectionAsync(cancellationToken);
        if (!await TryAcquireJobLockAsync(lockContext, cancellationToken))
        {
            KafkaEventLoggingMetrics.CompactionOverlaps.Add(1);
            logger.LogWarning("Skipped Kafka compaction because another scheduled run owns the advisory lock.");
            return;
        }

        try
        {
            long? watermark;
            await AcquireWatermarkLockAsync(lockContext, cancellationToken);
            try
            {
                watermark = await PendingSegments(lockContext)
                    .Select(segment => (long?)segment.Id)
                    .MaxAsync(cancellationToken);
            }
            finally
            {
                await ReleaseWatermarkLockAsync(lockContext, CancellationToken.None);
            }

            await LogBacklogAsync(lockContext, cancellationToken);

            var upserts = 0;
            var lateRepairs = 0;
            if (watermark.HasValue)
            {
                while (true)
                {
                    var projectedKeys = await PendingSegments(lockContext)
                        .AsNoTracking()
                        .Where(segment => segment.Id <= watermark.Value)
                        .Select(segment => new
                        {
                            segment.LocationIdentifier,
                            segment.DeviceId,
                            segment.EventHourStart
                        })
                        .Distinct()
                        .OrderBy(key => key.EventHourStart)
                        .ThenBy(key => key.LocationIdentifier)
                        .Take(_options.CompactionHourBatchSize)
                        .ToListAsync(cancellationToken);
                    var keys = projectedKeys
                        .Select(key => new SegmentGroupKey(
                            key.LocationIdentifier,
                            key.DeviceId,
                            key.EventHourStart))
                        .ToList();
                    if (keys.Count == 0) break;

                    await Parallel.ForEachAsync(
                        keys,
                        new ParallelOptions
                        {
                            MaxDegreeOfParallelism = _options.CompactionParallelism,
                            CancellationToken = cancellationToken
                        },
                        async (key, token) =>
                        {
                            var outcome = await CompactGroupAsync(key, watermark.Value, token);
                            if (outcome.Upserted) Interlocked.Increment(ref upserts);
                            if (outcome.WasLateRepair) Interlocked.Increment(ref lateRepairs);
                        });
                }
            }

            await FinalizeEligibleHoursAsync(cancellationToken);
            await ProcessPendingTimingPlansAsync(cancellationToken);
            await CleanupBatchMetadataAsync(cancellationToken);
            stopwatch.Stop();
            KafkaEventLoggingMetrics.CompactionDurationSeconds.Record(stopwatch.Elapsed.TotalSeconds);
            KafkaEventLoggingMetrics.CompressedHourUpserts.Add(upserts);
            KafkaEventLoggingMetrics.LateRepairs.Add(lateRepairs);
            logger.LogInformation(
                "Kafka compaction completed in {Elapsed}: {Upserts} compressed-hour upserts and {LateRepairs} late repairs.",
                stopwatch.Elapsed,
                upserts,
                lateRepairs);
            if (stopwatch.Elapsed > TimeSpan.FromMinutes(_options.CompactionWarningMinutes))
            {
                logger.LogWarning(
                    "Kafka compaction duration {Elapsed} exceeded the configured {WarningMinutes}-minute warning threshold.",
                    stopwatch.Elapsed,
                    _options.CompactionWarningMinutes);
            }
        }
        finally
        {
            await ReleaseJobLockAsync(lockContext, CancellationToken.None);
        }
    }

    private async Task<CompactionOutcome> CompactGroupAsync(
        SegmentGroupKey key,
        long watermark,
        CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
        EnsurePostgreSql(context);
        await using var transaction = await context.Database.BeginTransactionAsync(cancellationToken);
        var groupLockKey = $"{key.LocationIdentifier}:{key.DeviceId}:{key.EventHourStart:O}";
        await context.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT pg_advisory_xact_lock(hashtextextended({groupLockKey}, 0));",
            cancellationToken);

        var segments = await PendingSegments(context)
            .Where(segment =>
                segment.Id <= watermark &&
                segment.LocationIdentifier == key.LocationIdentifier &&
                segment.DeviceId == key.DeviceId &&
                segment.EventHourStart == key.EventHourStart)
            .OrderBy(segment => segment.Id)
            .ToListAsync(cancellationToken);
        if (segments.Count == 0)
        {
            await transaction.CommitAsync(cancellationToken);
            return default;
        }

        var hourStart = CreateLocalTimestampParameter("hourStart", key.EventHourStart);
        var hourEndValue = key.EventHourStart.AddHours(1);
        var hourEnd = CreateLocalTimestampParameter("hourEnd", hourEndValue);
        await context.Database.ExecuteSqlInterpolatedAsync($@"
            SELECT 1 FROM ""CompressedEvents""
            WHERE ""LocationIdentifier"" = {key.LocationIdentifier}
              AND ""DeviceId"" = {key.DeviceId}
              AND ""DataType"" = {nameof(IndianaEvent)}
              AND ""Start"" = {hourStart}
              AND ""End"" = {hourEnd}
            FOR UPDATE;",
            cancellationToken);
        var compressed = await context.IndiannaEvents
            .AsTracking()
            .SingleOrDefaultAsync(row =>
                row.LocationIdentifier == key.LocationIdentifier &&
                row.DeviceId == key.DeviceId &&
                row.Start == key.EventHourStart &&
                row.End == hourEndValue,
                cancellationToken);
        var events = compressed is null
            ? new HashSet<IndianaEvent>()
            : compressed.Data.ToHashSet();
        foreach (var segment in segments)
        {
            events.UnionWith(codec.Decode(key.LocationIdentifier, key.EventHourStart, segment.Data));
        }

        var ordered = events
            .OrderBy(item => item.Timestamp)
            .ThenBy(item => item.EventCode)
            .ThenBy(item => item.EventParam)
            .ToList();
        if (compressed is null)
        {
            compressed = new CompressedEventLogs<IndianaEvent>
            {
                LocationIdentifier = key.LocationIdentifier,
                DeviceId = key.DeviceId,
                Start = key.EventHourStart,
                End = hourEndValue,
                DataType = typeof(IndianaEvent),
                Data = ordered
            };
            context.IndiannaEvents.Add(compressed);
        }
        else
        {
            compressed.Data = ordered;
        }

        var now = DateTimeOffset.UtcNow;
        var state = await context.KafkaCompressedHourStates
            .AsTracking()
            .SingleOrDefaultAsync(candidate =>
                candidate.LocationIdentifier == key.LocationIdentifier &&
                candidate.DeviceId == key.DeviceId &&
                candidate.EventHourStart == key.EventHourStart,
                cancellationToken);
        if (state is null)
        {
            state = new KafkaCompressedHourState
            {
                LocationIdentifier = key.LocationIdentifier,
                DeviceId = key.DeviceId,
                EventHourStart = key.EventHourStart
            };
            context.KafkaCompressedHourStates.Add(state);
        }

        var wasLateRepair = state.FinalizedUtc.HasValue;
        state.LastCompactedUtc = now;
        if (wasLateRepair && segments.Any(segment => segment.ContainsTimingPlanEvents))
        {
            state.TimingPlansDirty = true;
        }

        context.KafkaEventSegments.RemoveRange(segments);
        await context.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new CompactionOutcome(true, wasLateRepair);
    }

    private static NpgsqlParameter CreateLocalTimestampParameter(string name, DateTime value) =>
        new(name, NpgsqlDbType.Timestamp)
        {
            Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified)
        };

    private async Task FinalizeEligibleHoursAsync(CancellationToken cancellationToken)
    {
        var localNow = DateTime.SpecifyKind(
            TimeZoneInfo.ConvertTime(DateTimeOffset.UtcNow, _timeZone).DateTime,
            DateTimeKind.Unspecified);
        var lastEligibleHour = localNow
            .AddHours(-1)
            .AddMinutes(-_options.AllowedLatenessMinutes);
        await using var scope = scopeFactory.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
        await context.KafkaCompressedHourStates
            .Where(state => state.FinalizedUtc == null && state.EventHourStart <= lastEligibleHour)
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(state => state.FinalizedUtc, DateTimeOffset.UtcNow)
                .SetProperty(state => state.TimingPlansDirty, true),
                cancellationToken);
    }

    private async Task ProcessPendingTimingPlansAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
            var keys = await context.KafkaCompressedHourStates
                .AsNoTracking()
                .Where(state => state.FinalizedUtc != null && state.TimingPlansDirty)
                .OrderBy(state => state.EventHourStart)
                .Select(state => new SegmentGroupKey(
                    state.LocationIdentifier,
                    state.DeviceId,
                    state.EventHourStart))
                .Take(_options.CompactionHourBatchSize)
                .ToListAsync(cancellationToken);
            if (keys.Count == 0) return;

            await Parallel.ForEachAsync(
                keys,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = _options.CompactionParallelism,
                    CancellationToken = cancellationToken
                },
                async (key, token) =>
                {
                    try
                    {
                        await ProcessTimingPlanGroupAsync(key, token);
                    }
                    catch (Exception exception)
                    {
                        KafkaEventLoggingMetrics.TimingPlanRetries.Add(1);
                        logger.LogError(
                            exception,
                            "Kafka timing-plan processing failed for {LocationIdentifier}/{DeviceId}/{EventHourStart}; it remains pending for the next scheduled invocation.",
                            key.LocationIdentifier,
                            key.DeviceId,
                            key.EventHourStart);
                        throw;
                    }
                });
        }
    }

    private async ValueTask ProcessTimingPlanGroupAsync(SegmentGroupKey key, CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
        var compressed = await context.IndiannaEvents
            .AsNoTracking()
            .SingleAsync(row =>
                row.LocationIdentifier == key.LocationIdentifier &&
                row.DeviceId == key.DeviceId &&
                row.Start == key.EventHourStart &&
                row.End == key.EventHourStart.AddHours(1),
                cancellationToken);
        var planEvents = compressed.Data
            .Where(item => item.EventCode == (short)IndianaEnumerations.CoordPatternChange)
            .OrderBy(item => item.Timestamp)
            .ToList();
        if (planEvents.Count > 0)
        {
            var workflow = new SignalTimingPlansWorkflow(
                scopeFactory,
                _options.TimingPlanBatchSize,
                _options.TimingPlanParallelProcesses,
                cancellationToken);
            await workflow.Initialize();
            workflow.Output.LinkTo(DataflowBlock.NullTarget<SignalTimingPlan>());
            foreach (var item in planEvents)
            {
                await workflow.Input.SendAsync(item, cancellationToken);
            }
            workflow.Input.Complete();
            await workflow.Output.Completion;
        }

        await context.KafkaCompressedHourStates
            .Where(state =>
                state.LocationIdentifier == key.LocationIdentifier &&
                state.DeviceId == key.DeviceId &&
                state.EventHourStart == key.EventHourStart)
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(state => state.TimingPlansProcessedUtc, DateTimeOffset.UtcNow)
                .SetProperty(state => state.TimingPlansDirty, false),
                cancellationToken);
    }

    private async Task CleanupBatchMetadataAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
        var cutoff = DateTimeOffset.UtcNow.AddDays(-_options.BatchMetadataRetentionDays);
        await context.KafkaIngestionBatches
            .Where(batch =>
                batch.ConsumerGroup == _options.GroupId &&
                batch.Topic == _options.Topic &&
                batch.CreatedUtc < cutoff &&
                !batch.Segments.Any())
            .ExecuteDeleteAsync(cancellationToken);
    }

    private async Task LogBacklogAsync(EventLogContext context, CancellationToken cancellationToken)
    {
        var checkpointUpdatedUtc = await context.KafkaIngestionCheckpoints
            .Where(checkpoint => checkpoint.ConsumerGroup == _options.GroupId && checkpoint.Topic == _options.Topic)
            .Select(checkpoint => (DateTimeOffset?)checkpoint.UpdatedUtc)
            .MinAsync(cancellationToken);
        if (checkpointUpdatedUtc.HasValue)
        {
            var checkpointAge = DateTimeOffset.UtcNow - checkpointUpdatedUtc.Value;
            KafkaEventLoggingMetrics.CheckpointAgeSeconds.Record(Math.Max(0, checkpointAge.TotalSeconds));
            logger.LogInformation("Oldest Kafka database checkpoint update is {CheckpointAge} old.", checkpointAge);
        }

        var pendingSegments = PendingSegments(context);
        var count = await pendingSegments.LongCountAsync(cancellationToken);
        KafkaEventLoggingMetrics.SegmentBacklogCount.Record(count);
        if (count == 0)
        {
            KafkaEventLoggingMetrics.SegmentBacklogBytes.Record(0);
            return;
        }

        var oldest = await pendingSegments
            .Select(segment => (DateTimeOffset?)segment.CreatedUtc)
            .MinAsync(cancellationToken);
        var bytes = await pendingSegments
            .SumAsync(segment => (long)segment.Data.Length, cancellationToken);
        var age = DateTimeOffset.UtcNow - oldest.Value;
        KafkaEventLoggingMetrics.SegmentBacklogBytes.Record(bytes);
        KafkaEventLoggingMetrics.OldestSegmentAgeSeconds.Record(Math.Max(0, age.TotalSeconds));
        logger.LogInformation(
            "Kafka segment backlog contains {SegmentCount} rows ({SegmentBytes} bytes); the oldest is {BacklogAge} old.",
            count,
            bytes,
            age);
        if (age >= TimeSpan.FromMinutes(_options.SegmentBacklogWarningMinutes))
        {
            logger.LogWarning(
                "Kafka segment backlog contains {SegmentCount} rows and is {BacklogMinutes:F1} minutes old.",
                count,
                age.TotalMinutes);
        }
    }

    private static void EnsurePostgreSql(EventLogContext context)
    {
        if (!context.Database.IsNpgsql())
        {
            throw new NotSupportedException("Kafka event compaction requires PostgreSQL for EventLogContext.");
        }
    }

    private IQueryable<KafkaEventSegment> PendingSegments(EventLogContext context) =>
        context.KafkaEventSegments.Where(segment =>
            segment.Batch.ConsumerGroup == _options.GroupId &&
            segment.Batch.Topic == _options.Topic);

    private static async Task<bool> TryAcquireJobLockAsync(EventLogContext context, CancellationToken cancellationToken)
    {
        await using var command = context.Database.GetDbConnection().CreateCommand();
        command.CommandText = "SELECT pg_try_advisory_lock(@lockId);";
        var parameter = command.CreateParameter();
        parameter.ParameterName = "@lockId";
        parameter.DbType = DbType.Int64;
        parameter.Value = KafkaAdvisoryLockIds.CompactionJob;
        command.Parameters.Add(parameter);
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static async Task ReleaseJobLockAsync(EventLogContext context, CancellationToken cancellationToken)
    {
        await using var command = context.Database.GetDbConnection().CreateCommand();
        command.CommandText = "SELECT pg_advisory_unlock(@lockId);";
        var parameter = command.CreateParameter();
        parameter.ParameterName = "@lockId";
        parameter.DbType = DbType.Int64;
        parameter.Value = KafkaAdvisoryLockIds.CompactionJob;
        command.Parameters.Add(parameter);
        await command.ExecuteScalarAsync(cancellationToken);
    }

    private static async Task AcquireWatermarkLockAsync(
        EventLogContext context,
        CancellationToken cancellationToken)
    {
        await using var command = context.Database.GetDbConnection().CreateCommand();
        command.CommandText = "SELECT pg_advisory_lock(@lockId);";
        var parameter = command.CreateParameter();
        parameter.ParameterName = "@lockId";
        parameter.DbType = DbType.Int64;
        parameter.Value = KafkaAdvisoryLockIds.IngestionWatermark;
        command.Parameters.Add(parameter);
        await command.ExecuteScalarAsync(cancellationToken);
    }

    private static async Task ReleaseWatermarkLockAsync(
        EventLogContext context,
        CancellationToken cancellationToken)
    {
        await using var command = context.Database.GetDbConnection().CreateCommand();
        command.CommandText = "SELECT pg_advisory_unlock(@lockId);";
        var parameter = command.CreateParameter();
        parameter.ParameterName = "@lockId";
        parameter.DbType = DbType.Int64;
        parameter.Value = KafkaAdvisoryLockIds.IngestionWatermark;
        command.Parameters.Add(parameter);
        await command.ExecuteScalarAsync(cancellationToken);
    }

    private sealed record SegmentGroupKey(string LocationIdentifier, int DeviceId, DateTime EventHourStart);
    private readonly record struct CompactionOutcome(bool Upserted, bool WasLateRepair);
}
