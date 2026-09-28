#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using System.ComponentModel.DataAnnotations;

namespace Utah.Udot.Atspm.Infrastructure.Configuration;

/// <summary>
/// Settings for durable event-log ingestion from Kafka.
/// </summary>
public sealed class KafkaEventLoggingConfiguration
{
    public string BootstrapServers { get; set; } = string.Empty;

    [Required]
    public string Topic { get; set; } = string.Empty;

    [Required]
    public string GroupId { get; set; } = "atspm-event-log-utility";

    public string ClientId { get; set; } = $"event-log-utility-{Environment.MachineName}-{Environment.ProcessId}";

    [Required]
    public string TimeZone { get; set; } = "America/New_York";

    [RegularExpression("(?i)earliest|latest", ErrorMessage = "AutoOffsetReset must be earliest or latest.")]
    public string AutoOffsetReset { get; set; } = "earliest";

    [Range(1, 50000)]
    public int SegmentMaxMessagesPerPartition { get; set; } = 50000;

    [Range(1, 600)]
    public int SegmentFlushSeconds { get; set; } = 60;

    [Range(1, 1000000)]
    public int BoundedCapacity { get; set; } = 50000;

    [Range(1, 3600)]
    public int DeviceCacheRefreshSeconds { get; set; } = 60;

    [Range(0, 1440)]
    public int AllowedLatenessMinutes { get; set; } = 5;

    [Range(1, 1000)]
    public int CompactionHourBatchSize { get; set; } = 100;

    [Range(1, 32)]
    public int CompactionParallelism { get; set; } = 4;

    [Range(1, 3650)]
    public int BatchMetadataRetentionDays { get; set; } = 7;

    /// <summary>Legacy compatibility setting, ignored. Rejected records are discarded.</summary>
    public string DeadLetterTopic { get; set; } = string.Empty;

    [Range(1, 168)]
    public int LagWarningHours { get; set; } = 12;

    [Range(1, 168)]
    public int LagCriticalHours { get; set; } = 18;

    [Range(1, 60)]
    public int CompactionWarningMinutes { get; set; } = 12;

    [Range(1, 1440)]
    public int SegmentBacklogWarningMinutes { get; set; } = 30;

    [Range(1, 1000000)]
    public int TimingPlanBatchSize { get; set; } = 50000;

    [Range(1, 100)]
    public int TimingPlanParallelProcesses { get; set; } = 5;

    [Range(0, 72)]
    public int SignalTimingPlanOffsetHours { get; set; } = 12;

    public DateTimeOffset EarliestAcceptedTimestampUtc { get; set; } = new(1980, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Range(0, 1440)]
    public int MaximumFutureSkewMinutes { get; set; } = 5;
}
