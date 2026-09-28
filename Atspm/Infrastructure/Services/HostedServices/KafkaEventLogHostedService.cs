#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using System.Text;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

namespace Utah.Udot.Atspm.Infrastructure.Services.HostedServices;

/// <summary>
/// Continuously consumes Kafka and durably writes bounded compressed partition segments.
/// </summary>
public sealed class KafkaEventLogHostedService(
    ILogger<KafkaEventLogHostedService> logger,
    IOptions<KafkaEventLoggingConfiguration> options,
    KafkaEventMessageMapper mapper,
    IKafkaBatchWriter writer,
    IKafkaConsumerFactory consumerFactory) : BackgroundService
{
    private static readonly Encoding StrictUtf8 = new UTF8Encoding(false, true);
    private readonly KafkaEventLoggingConfiguration _options = options.Value;
    private readonly Dictionary<TopicPartition, PartitionBuffer> _buffers = [];
    private readonly Dictionary<TopicPartition, DateTimeOffset> _lastLagWarningUtc = [];
    private readonly Dictionary<TopicPartition, DateTimeOffset> _lastLagMeasurementUtc = [];
    private int _recoveryFailures;
    private readonly Dictionary<TopicPartition, string> _partitionTopicIds = [];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // .NET 8 executes synchronously until the first incomplete await. Polling
        // an empty topic must not block Host.StartAsync or its command handler.
        await Task.Yield();
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeSessionAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (ConsumeException exception) when (stoppingToken.IsCancellationRequested && exception.InnerException is OperationCanceledException) { break; }
            catch (Exception exception)
            {
                var delay = KafkaRecovery.RetryDelay(++_recoveryFailures);
                logger.LogWarning(exception,
                    "Kafka ingestion interrupted; recreating the consumer in {DelaySeconds}s. Resume from the database checkpoint when available, otherwise from the earliest retained Kafka data. Uncommitted deliveries will be replayed.", delay.TotalSeconds);
                try { await Task.Delay(delay, stoppingToken); }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            }
        }
    }

    private async Task ConsumeSessionAsync(CancellationToken stoppingToken)
    {
        using var consumer = consumerFactory.Create((client, partitions) =>
        {
            // Callbacks execute on the Consume thread. Bound each dependency call;
            // an exception tears down this session and causes a fresh assignment.
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(30));
            try
            {
                var topicId = consumerFactory.TopicIdAsync(timeout.Token).GetAwaiter().GetResult();
                return partitions.Select(partition =>
                {
                    _buffers.Remove(partition);
                    var watermarks = client.QueryWatermarkOffsets(partition, TimeSpan.FromSeconds(10));
                    var offset = writer.PreparePartitionAsync(partition.Topic, partition.Partition.Value, topicId,
                        watermarks.Low.Value, watermarks.High.Value, timeout.Token).GetAwaiter().GetResult();
                    _partitionTopicIds[partition] = topicId;
                    logger.LogInformation("Resuming {Partition} at database checkpoint {Offset}; topic ID {TopicId}.", partition, offset, topicId);
                    return new TopicPartitionOffset(partition, new Offset(offset));
                }).ToArray();
            }
            catch (OperationCanceledException exception) when (!stoppingToken.IsCancellationRequested)
            { throw new TimeoutException("Kafka partition checkpoint initialization timed out.", exception); }
        }, (_, partitions) =>
        {
            // Never flush after losing ownership. The new owner resumes the durable
            // checkpoint, so all uncommitted deliveries are replayed safely.
            foreach (var partition in partitions)
            {
                _buffers.Remove(partition.TopicPartition);
                _partitionTopicIds.Remove(partition.TopicPartition);
            }
        });
        try
        {
            consumer.Subscribe(_options.Topic);
            logger.LogInformation("Consuming Kafka topic {Topic} from {BootstrapServers} with group {GroupId}.",
                _options.Topic, _options.BootstrapServers, _options.GroupId);
            var lastIdentityCheck = DateTimeOffset.UtcNow;
            while (!stoppingToken.IsCancellationRequested)
            {
                // A deleted/recreated topic can leave a consumer polling an old
                // assignment without delivering an error or a new record. Detect
                // that while idle instead of waiting for a flush/rebalance.
                if (DateTimeOffset.UtcNow - lastIdentityCheck >= TimeSpan.FromSeconds(10))
                {
                    var topicId = await consumerFactory.TopicIdAsync(stoppingToken);
                    if (_partitionTopicIds.Values.Any(assignedId => assignedId != topicId))
                        throw new KafkaRecoveryRequiredException("Kafka topic changed while idle; recreating the consumer to resume retained data.");
                    lastIdentityCheck = DateTimeOffset.UtcNow;
                }
                ConsumeResult<byte[], byte[]>? result;
                try { result = consumer.Consume(TimeSpan.FromMilliseconds(250)); }
                catch (ConsumeException exception) when (exception.Error.Code is ErrorCode.OffsetOutOfRange or ErrorCode.Local_AutoOffsetReset)
                { throw new KafkaRecoveryRequiredException($"Kafka offset is no longer available: {exception.Error.Reason}. Rejoining to resume at the earliest retained data."); }

                if (result is not null && !result.IsPartitionEOF)
                {
                    // A database or mapping dependency failure must not allow another Consume to pass
                    // the failed record. Restart and seek from the durable checkpoint.
                    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                    timeout.CancelAfter(TimeSpan.FromSeconds(60));
                    try { await BufferAsync(consumer, result, timeout.Token); }
                    catch (OperationCanceledException exception) when (!stoppingToken.IsCancellationRequested)
                    { throw new TimeoutException("Kafka event mapping timed out.", exception); }
                    LogLagIfNeeded(consumer, result);
                }
                using var flushTimeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                flushTimeout.CancelAfter(TimeSpan.FromSeconds(60));
                try { await FlushDueAsync(consumer, flushTimeout.Token); }
                catch (OperationCanceledException exception) when (!stoppingToken.IsCancellationRequested)
                { throw new TimeoutException("Kafka batch persistence timed out.", exception); }
            }
        }
        finally
        {
            // Discard only memory; the DB checkpoint is unchanged for unpersisted
            // messages. Also avoid an unbounded final flush during a dependency outage.
            _buffers.Clear();
            _partitionTopicIds.Clear();
            _lastLagMeasurementUtc.Clear();
            _lastLagWarningUtc.Clear();
            try { consumer.Close(); }
            catch (KafkaException exception) { logger.LogWarning(exception, "Kafka consumer close failed during recovery/shutdown."); }
        }
    }

    private async Task BufferAsync(
        IConsumer<byte[], byte[]> consumer,
        ConsumeResult<byte[], byte[]> result,
        CancellationToken cancellationToken)
    {
        var topicPartition = result.TopicPartition;
        if (!_buffers.TryGetValue(topicPartition, out var buffer))
        {
            buffer = new PartitionBuffer(DateTimeOffset.UtcNow);
            _buffers.Add(topicPartition, buffer);
        }

        if (buffer.Messages.Count > 0 && result.Offset.Value != buffer.Messages[^1].Offset + 1)
        {
            // Cooperative rebalances can resume a partition from the broker's committed
            // offset while a previously assigned batch is still buffered. Persist that
            // batch first; the database checkpoint then skips replayed records or
            // advances to the next available record after a delivery gap.
            await FlushBufferAsync(consumer, topicPartition, buffer, cancellationToken);
        }

        var message = new KafkaEventMessage(
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            DecodeUtf8(result.Message.Key),
            DecodeUtf8(result.Message.Value),
            DateTimeOffset.UtcNow);
        buffer.Messages.Add(await mapper.MapAsync(message, cancellationToken));
    }

    private async Task FlushDueAsync(
        IConsumer<byte[], byte[]> consumer,
        CancellationToken cancellationToken)
    {
        var now = DateTimeOffset.UtcNow;
        var totalBuffered = _buffers.Values.Sum(buffer => buffer.Messages.Count);
        foreach (var pair in _buffers.ToArray())
        {
            var buffer = pair.Value;
            var due = buffer.Messages.Count >= _options.SegmentMaxMessagesPerPartition ||
                      now - buffer.StartedUtc >= TimeSpan.FromSeconds(_options.SegmentFlushSeconds) ||
                      totalBuffered >= _options.BoundedCapacity;
            if (!due || buffer.Messages.Count == 0) continue;

            var flushedCount = buffer.Messages.Count;
            await FlushBufferAsync(consumer, pair.Key, buffer, cancellationToken);
            totalBuffered -= flushedCount;
        }
    }

    private async Task FlushBufferAsync(
        IConsumer<byte[], byte[]> consumer,
        TopicPartition topicPartition,
        PartitionBuffer buffer,
        CancellationToken cancellationToken)
    {
        if (buffer.Messages.Count == 0) return;

        var currentTopicId = await consumerFactory.TopicIdAsync(cancellationToken);
        if (!_partitionTopicIds.TryGetValue(topicPartition, out var assignedTopicId) || currentTopicId != assignedTopicId)
            throw new KafkaRecoveryRequiredException("Kafka topic identity changed while consuming; rejoining to resume from retained data.");
        // Validation failures are discarded. The writer atomically saves accepted
        // segments, counts for the whole batch, and the checkpoint past all records.
        // Infrastructure failures still throw and replay from the durable checkpoint.
        var persisted = await writer.PersistAsync(buffer.Messages, cancellationToken);
        try
        {
            consumer.Commit(new[]
            {
                new TopicPartitionOffset(topicPartition, new Offset(persisted.NextOffset))
            });
        }
        catch (KafkaException exception)
        {
            // The database checkpoint is authoritative. A failed or revoked-partition
            // commit only causes a replay, which PersistAsync safely skips.
            logger.LogWarning(
                exception,
                "Kafka offset commit failed for {TopicPartition} at {NextOffset}; the database checkpoint will recover the replay.",
                topicPartition,
                persisted.NextOffset);
        }

        var counts = persisted.DispositionCounts;
        var skipped = counts.GetValueOrDefault(KafkaEventDisposition.DisabledDevice);
        logger.LogInformation(
            "Persisted Kafka {TopicPartition} through offset {Offset}: {Accepted} accepted, {SkippedDisabled} skipped (disabled/inactive), {UnknownDevice} discarded (unknown device), {InvalidKey} invalid key, {InvalidPayload} invalid payload, {InvalidTimestamp} invalid timestamp, {ValueOutOfRange} out-of-range values; {Segments} compressed segments ({SegmentBytes} bytes). Discarded payloads are not retained or published.",
            topicPartition,
            persisted.NextOffset - 1,
            persisted.AcceptedCount,
            skipped,
            counts.GetValueOrDefault(KafkaEventDisposition.UnknownLocation),
            counts.GetValueOrDefault(KafkaEventDisposition.InvalidKey),
            counts.GetValueOrDefault(KafkaEventDisposition.InvalidPayload),
            counts.GetValueOrDefault(KafkaEventDisposition.InvalidTimestamp),
            counts.GetValueOrDefault(KafkaEventDisposition.ValueOutOfRange),
            persisted.SegmentCount,
            persisted.SegmentBytes);
        KafkaEventLoggingMetrics.PersistedMessages.Add(persisted.AcceptedCount + persisted.RejectedCount);
        KafkaEventLoggingMetrics.SkippedMessages.Add(skipped);
        foreach (var count in counts.Where(item => item.Key is not KafkaEventDisposition.Accepted and not KafkaEventDisposition.DisabledDevice))
            KafkaEventLoggingMetrics.DiscardedMessages.Add(count.Value, new KeyValuePair<string, object?>("reason", count.Key.ToString()));
        KafkaEventLoggingMetrics.CreatedSegments.Add(persisted.SegmentCount);
        KafkaEventLoggingMetrics.CreatedSegmentBytes.Add(persisted.SegmentBytes);
        buffer.Messages.Clear();
        buffer.StartedUtc = DateTimeOffset.UtcNow;
        _recoveryFailures = 0;
    }

    private void LogLagIfNeeded(
        IConsumer<byte[], byte[]> consumer,
        ConsumeResult<byte[], byte[]> result)
    {
        if (result.Message.Timestamp.Type == TimestampType.NotAvailable) return;
        var age = DateTimeOffset.UtcNow - result.Message.Timestamp.UtcDateTime;
        if (!_lastLagMeasurementUtc.TryGetValue(result.TopicPartition, out var lastMeasurement) ||
            DateTimeOffset.UtcNow - lastMeasurement >= TimeSpan.FromMinutes(1))
        {
            try
            {
                var watermark = consumer.QueryWatermarkOffsets(result.TopicPartition, TimeSpan.FromSeconds(2));
                var lag = Math.Max(0, watermark.High.Value - result.Offset.Value - 1);
                KafkaEventLoggingMetrics.ConsumerLagMessages.Record(lag);
                KafkaEventLoggingMetrics.ConsumerEventAgeSeconds.Record(Math.Max(0, age.TotalSeconds));
                logger.LogDebug(
                    "Kafka lag for {TopicPartition} is {LagMessages} messages; current event age is {AgeHours:F2} hours.",
                    result.TopicPartition,
                    lag,
                    age.TotalHours);
            }
            catch (KafkaException exception)
            {
                logger.LogDebug(exception, "Could not query Kafka high watermark for {TopicPartition}.", result.TopicPartition);
            }

            _lastLagMeasurementUtc[result.TopicPartition] = DateTimeOffset.UtcNow;
        }

        var threshold = TimeSpan.FromHours(_options.LagWarningHours);
        if (age < threshold) return;

        if (_lastLagWarningUtc.TryGetValue(result.TopicPartition, out var last) &&
            DateTimeOffset.UtcNow - last < TimeSpan.FromMinutes(5))
        {
            return;
        }

        var critical = age >= TimeSpan.FromHours(_options.LagCriticalHours);
        logger.Log(
            critical ? LogLevel.Critical : LogLevel.Warning,
            "Kafka event age for {TopicPartition} is {AgeHours:F1} hours; warning={WarningHours}h critical={CriticalHours}h.",
            result.TopicPartition,
            age.TotalHours,
            _options.LagWarningHours,
            _options.LagCriticalHours);
        _lastLagWarningUtc[result.TopicPartition] = DateTimeOffset.UtcNow;
    }

    private static string? DecodeUtf8(byte[]? bytes)
    {
        if (bytes is null) return null;
        try { return StrictUtf8.GetString(bytes); }
        catch (DecoderFallbackException) { return null; }
    }

    private sealed class PartitionBuffer(DateTimeOffset startedUtc)
    {
        public DateTimeOffset StartedUtc { get; set; } = startedUtc;
        public List<KafkaMappedEvent> Messages { get; } = [];
    }
}
