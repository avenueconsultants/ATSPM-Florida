#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

namespace Utah.Udot.Atspm.Data.Models.EventLogModels;

/// <summary>
/// Authoritative PostgreSQL checkpoint for one Kafka consumer-group partition.
/// </summary>
public sealed class KafkaIngestionCheckpoint
{
    public string ConsumerGroup { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public int Partition { get; set; }
    public long NextOffset { get; set; }
    public string? TopicId { get; set; }
    public long Generation { get; set; }
    public DateTimeOffset UpdatedUtc { get; set; }
}

/// <summary>
/// Audit metadata for one contiguous Kafka partition batch.
/// </summary>
public sealed class KafkaIngestionBatch
{
    public Guid Id { get; set; }
    public long Generation { get; set; }
    public string ConsumerGroup { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public int Partition { get; set; }
    public long StartOffset { get; set; }
    public long EndOffset { get; set; }
    public int MessageCount { get; set; }
    public int AcceptedCount { get; set; }
    public int RejectedCount { get; set; }
    public DateTimeOffset CreatedUtc { get; set; }
    public ICollection<KafkaEventSegment> Segments { get; set; } = [];
}

/// <summary>
/// A compressed, immutable subset of a Kafka batch for one location/device/hour.
/// </summary>
public sealed class KafkaEventSegment
{
    public long Id { get; set; }
    public Guid BatchId { get; set; }
    public string LocationIdentifier { get; set; } = string.Empty;
    public int DeviceId { get; set; }
    public DateTime EventHourStart { get; set; }
    public byte[] Data { get; set; } = [];
    public int EventCount { get; set; }
    public DateTime FirstEventTimestampLocal { get; set; }
    public DateTime LastEventTimestampLocal { get; set; }
    public bool ContainsTimingPlanEvents { get; set; }
    public DateTimeOffset CreatedUtc { get; set; }
    public KafkaIngestionBatch Batch { get; set; } = null!;
}

/// <summary>
/// Tracks compaction, finalization, and timing-plan repair for one compressed hour.
/// </summary>
public sealed class KafkaCompressedHourState
{
    public string LocationIdentifier { get; set; } = string.Empty;
    public int DeviceId { get; set; }
    public DateTime EventHourStart { get; set; }
    public DateTimeOffset LastCompactedUtc { get; set; }
    public DateTimeOffset? FinalizedUtc { get; set; }
    public DateTimeOffset? TimingPlansProcessedUtc { get; set; }
    public bool TimingPlansDirty { get; set; }
}
