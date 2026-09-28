#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using System.Diagnostics.Metrics;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

/// <summary>
/// Instruments emitted by Kafka event ingestion and compaction. A configured
/// <see cref="MeterListener"/> or OpenTelemetry meter provider can export them.
/// </summary>
public static class KafkaEventLoggingMetrics
{
    public const string MeterName = "Utah.Udot.Atspm.KafkaEventLogging";
    private static readonly Meter Meter = new(MeterName, "1.0.0");

    public static readonly Counter<long> PersistedMessages =
        Meter.CreateCounter<long>("atspm.kafka.persisted_messages");
    public static readonly Counter<long> SkippedMessages =
        Meter.CreateCounter<long>("atspm.kafka.skipped_messages");
    public static readonly Counter<long> DiscardedMessages =
        Meter.CreateCounter<long>("atspm.kafka.discarded_messages");
    public static readonly Counter<long> CreatedSegments =
        Meter.CreateCounter<long>("atspm.kafka.created_segments");
    public static readonly Counter<long> CreatedSegmentBytes =
        Meter.CreateCounter<long>("atspm.kafka.created_segment_bytes", "By");
    public static readonly Histogram<long> ConsumerLagMessages =
        Meter.CreateHistogram<long>("atspm.kafka.consumer_lag_messages", "messages");
    public static readonly Histogram<double> ConsumerEventAgeSeconds =
        Meter.CreateHistogram<double>("atspm.kafka.consumer_event_age_seconds", "s");
    public static readonly Histogram<double> CheckpointAgeSeconds =
        Meter.CreateHistogram<double>("atspm.kafka.checkpoint_age_seconds", "s");
    public static readonly Histogram<long> SegmentBacklogCount =
        Meter.CreateHistogram<long>("atspm.kafka.segment_backlog_count", "segments");
    public static readonly Histogram<long> SegmentBacklogBytes =
        Meter.CreateHistogram<long>("atspm.kafka.segment_backlog_bytes", "By");
    public static readonly Histogram<double> OldestSegmentAgeSeconds =
        Meter.CreateHistogram<double>("atspm.kafka.oldest_segment_age_seconds", "s");
    public static readonly Histogram<double> CompactionDurationSeconds =
        Meter.CreateHistogram<double>("atspm.kafka.compaction_duration_seconds", "s");
    public static readonly Counter<long> CompressedHourUpserts =
        Meter.CreateCounter<long>("atspm.kafka.compressed_hour_upserts");
    public static readonly Counter<long> LateRepairs =
        Meter.CreateCounter<long>("atspm.kafka.late_repairs");
    public static readonly Counter<long> TimingPlanRetries =
        Meter.CreateCounter<long>("atspm.kafka.timing_plan_retries");
    public static readonly Counter<long> CompactionOverlaps =
        Meter.CreateCounter<long>("atspm.kafka.compaction_overlaps");
}
