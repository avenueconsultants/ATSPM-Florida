#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Logging;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models.EventLogModels;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

public sealed record KafkaBatchPersistResult(
    long NextOffset,
    int AcceptedCount,
    int RejectedCount,
    int SegmentCount,
    long SegmentBytes)
{
    // Counts cover only newly checkpointed records, excluding replayed offsets.
    public IReadOnlyDictionary<KafkaEventDisposition, int> DispositionCounts { get; init; }
        = new Dictionary<KafkaEventDisposition, int>();
}

/// <summary>
/// Describes the part of a contiguous Kafka delivery that has not already been checkpointed.
/// </summary>
public sealed record KafkaCheckpointRange(long ExpectedOffset, int PendingStartIndex, long NextOffset);

/// <summary>
/// Applies the authoritative database checkpoint to a contiguous Kafka partition delivery.
/// </summary>
public static class KafkaCheckpointRangeResolver
{
    public static KafkaCheckpointRange Resolve(
        long? checkpointNextOffset,
        IReadOnlyList<KafkaMappedEvent> messages)
    {
        if (messages.Count == 0)
        {
            throw new ArgumentException("A Kafka partition batch cannot be empty.", nameof(messages));
        }

        ValidateContiguous(messages);
        var first = messages[0];
        var expectedOffset = checkpointNextOffset ?? first.Offset;
        if (expectedOffset < first.Offset)
        {
            // Compacted/deleted offsets can be missing inside the retained range.
            // Kafka delivered the next available record; continue from it.
            expectedOffset = first.Offset;
        }

        var pendingStartIndex = 0;
        while (pendingStartIndex < messages.Count && messages[pendingStartIndex].Offset < expectedOffset)
        {
            pendingStartIndex++;
        }

        if (pendingStartIndex == messages.Count)
        {
            return new KafkaCheckpointRange(expectedOffset, pendingStartIndex, expectedOffset);
        }

        if (messages[pendingStartIndex].Offset != expectedOffset)
        {
            throw new InvalidOperationException(
                $"Kafka checkpoint gap or retention loss for {first.Topic}[{first.Partition}]: expected {expectedOffset}, received {messages[pendingStartIndex].Offset}.");
        }

        return new KafkaCheckpointRange(expectedOffset, pendingStartIndex, messages[^1].Offset + 1);
    }

    public static void ValidateContiguous(IReadOnlyList<KafkaMappedEvent> messages)
    {
        var first = messages[0];
        for (var index = 1; index < messages.Count; index++)
        {
            var previous = messages[index - 1];
            var current = messages[index];
            if (current.Topic != first.Topic || current.Partition != first.Partition)
            {
                throw new InvalidOperationException("A Kafka persistence batch must contain exactly one topic partition.");
            }

            if (current.Offset != previous.Offset + 1)
            {
                throw new InvalidOperationException(
                    $"Kafka partition batch is not contiguous: offset {previous.Offset} is followed by {current.Offset}.");
            }
        }
    }
}

/// <summary>
/// Persists a contiguous partition batch as compressed location-hour segments and advances its checkpoint.
/// </summary>
public sealed class KafkaSegmentBatchWriter(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaEventLoggingConfiguration> options,
    KafkaEventSegmentCodec codec,
    ILogger<KafkaSegmentBatchWriter>? logger = null) : IKafkaBatchWriter
{
    private readonly KafkaEventLoggingConfiguration _options = options.Value;
    private readonly Dictionary<(string Topic, int Partition), (string TopicId, long Generation)> _topicIds = [];

    public async Task<long> PreparePartitionAsync(string topic, int partition, string topicId,
        long low, long high, CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
        if (!context.Database.IsNpgsql()) throw new NotSupportedException("Kafka ingestion requires PostgreSQL.");
        await using var transaction = await context.Database.BeginTransactionAsync(cancellationToken);
        var key = $"{_options.GroupId}:{topic}:{partition}";
        await context.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT pg_advisory_xact_lock(hashtextextended({key}, 0));", cancellationToken);
        var checkpoint = await context.KafkaIngestionCheckpoints.AsTracking().SingleOrDefaultAsync(
            item => item.ConsumerGroup == _options.GroupId && item.Topic == topic && item.Partition == partition, cancellationToken);
        var offset = KafkaRecovery.ResumeOffset(checkpoint?.NextOffset, checkpoint?.TopicId, topicId, low, high,
            string.Equals(_options.AutoOffsetReset, "latest", StringComparison.OrdinalIgnoreCase));
        if (checkpoint is null)
        {
            checkpoint = new KafkaIngestionCheckpoint { ConsumerGroup = _options.GroupId, Topic = topic,
                Partition = partition, NextOffset = offset, UpdatedUtc = DateTimeOffset.UtcNow };
            context.KafkaIngestionCheckpoints.Add(checkpoint);
        }
        else if (checkpoint.NextOffset != offset || (checkpoint.TopicId is not null && checkpoint.TopicId != topicId))
        {
            logger?.LogWarning("Kafka continuity gap for {Topic}[{Partition}]: previous topic ID {PreviousTopicId}, current {TopicId}, old checkpoint {OldOffset}, retained range [{Low}, {High}), resuming at {Offset}. Historical backfill is separate.",
                topic, partition, checkpoint.TopicId, topicId, checkpoint.NextOffset, low, high, offset);
            checkpoint.NextOffset = offset;
            checkpoint.Generation = checked(checkpoint.Generation + 1);
            checkpoint.UpdatedUtc = DateTimeOffset.UtcNow;
        }
        else if (checkpoint.TopicId is null)
            logger?.LogWarning("Binding legacy checkpoint for {Topic}[{Partition}] at {Offset} to Kafka topic ID {TopicId}.", topic, partition, offset, topicId);
        checkpoint.TopicId = topicId;
        await context.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        _topicIds[(topic, partition)] = (topicId, checkpoint.Generation);
        return offset;
    }

    public async Task<KafkaBatchPersistResult> PersistAsync(
        IReadOnlyList<KafkaMappedEvent> messages,
        CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
        {
            throw new ArgumentException("A Kafka partition batch cannot be empty.", nameof(messages));
        }

        await using var scope = scopeFactory.CreateAsyncScope();
        var context = scope.ServiceProvider.GetRequiredService<EventLogContext>();
        if (!context.Database.IsNpgsql())
        {
            throw new NotSupportedException("Kafka event ingestion requires PostgreSQL for EventLogContext.");
        }

        await context.Database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await context.Database.BeginTransactionAsync(cancellationToken);
        var first = messages[0];
        // Shared ingestion locks allow concurrent partition writers. The compactor
        // briefly takes the exclusive counterpart while it captures its watermark,
        // ensuring no lower identity can commit after that snapshot.
        await context.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT pg_advisory_xact_lock_shared({KafkaAdvisoryLockIds.IngestionWatermark});",
            cancellationToken);
        var checkpointLockKey = $"{_options.GroupId}:{first.Topic}:{first.Partition}";
        await context.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT pg_advisory_xact_lock(hashtextextended({checkpointLockKey}, 0));",
            cancellationToken);
        var checkpoint = await context.KafkaIngestionCheckpoints
            .FromSqlInterpolated($@"
                SELECT * FROM ""KafkaIngestionCheckpoint""
                WHERE ""ConsumerGroup"" = {_options.GroupId}
                  AND ""Topic"" = {first.Topic}
                  AND ""Partition"" = {first.Partition}
                FOR UPDATE")
            .AsTracking()
            .SingleOrDefaultAsync(cancellationToken);

        if (checkpoint is null ||
            !_topicIds.TryGetValue((first.Topic, first.Partition), out var identity) ||
            checkpoint.TopicId != identity.TopicId || checkpoint.Generation != identity.Generation)
            throw new KafkaRecoveryRequiredException("Partition identity was not prepared or changed before persistence; refusing to advance its checkpoint.");
        var range = KafkaCheckpointRangeResolver.Resolve(checkpoint.NextOffset, messages);
        if (range.ExpectedOffset > checkpoint.NextOffset)
            logger?.LogWarning("Kafka delivery gap for {Topic}[{Partition}]: checkpoint {OldOffset}, next available record {AvailableOffset}. Continuing ingestion; historical backfill is separate.",
                first.Topic, first.Partition, checkpoint.NextOffset, range.ExpectedOffset);

        var pending = messages.Skip(range.PendingStartIndex).ToArray();
        if (pending.Length == 0)
        {
            await transaction.CommitAsync(cancellationToken);
            return new KafkaBatchPersistResult(checkpoint.NextOffset, 0, 0, 0, 0);
        }

        var now = DateTimeOffset.UtcNow;
        var accepted = pending.Where(message => message.IsAccepted).ToArray();
        var batch = new KafkaIngestionBatch
        {
            Id = Guid.NewGuid(),
            Generation = checkpoint.Generation,
            ConsumerGroup = _options.GroupId,
            Topic = first.Topic,
            Partition = first.Partition,
            StartOffset = pending[0].Offset,
            EndOffset = pending[^1].Offset,
            MessageCount = pending.Length,
            AcceptedCount = accepted.Length,
            RejectedCount = pending.Length - accepted.Length,
            CreatedUtc = now
        };

        foreach (var group in accepted.GroupBy(message => new
                 {
                     LocationIdentifier = message.LocationIdentifier!,
                     DeviceId = message.DeviceId!.Value,
                     EventHourStart = message.EventHourStart!.Value
                 }))
        {
            var events = group.Select(message => message.ToIndianaEvent()).ToArray();
            batch.Segments.Add(new KafkaEventSegment
            {
                LocationIdentifier = group.Key.LocationIdentifier,
                DeviceId = group.Key.DeviceId,
                EventHourStart = group.Key.EventHourStart,
                Data = codec.Encode(group.Key.EventHourStart, events),
                EventCount = events.Distinct().Count(),
                FirstEventTimestampLocal = events.Min(item => item.Timestamp),
                LastEventTimestampLocal = events.Max(item => item.Timestamp),
                ContainsTimingPlanEvents = codec.ContainsTimingPlanEvents(events),
                CreatedUtc = now
            });
        }

        context.KafkaIngestionBatches.Add(batch);
        checkpoint.NextOffset = range.NextOffset;
        checkpoint.UpdatedUtc = now;
        await context.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return new KafkaBatchPersistResult(
            checkpoint.NextOffset,
            batch.AcceptedCount,
            batch.RejectedCount,
            batch.Segments.Count,
            batch.Segments.Sum(segment => (long)segment.Data.Length))
        {
            DispositionCounts = pending.GroupBy(message => message.Disposition)
                .ToDictionary(group => group.Key, group => group.Count())
        };
    }

}
