#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using System.CommandLine;
using System.CommandLine.Binding;
using Utah.Udot.Atspm.Infrastructure.Services.HostedServices;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using static Utah.Udot.Atspm.EventLogUtility.Commands.KafkaCommandOptions;

namespace Utah.Udot.Atspm.EventLogUtility.Commands;

/// <summary>
/// Performs one finite merge of pending Kafka segments into hourly event logs.
/// </summary>
public sealed class KafkaCompactConsoleCommand : Command, ICommandOption
{
    public KafkaCompactConsoleCommand() : base("kafka-compact", "Merge pending Kafka segments into hourly ATSPM event logs and exit")
    {
        AddOption(TopicOption);
        AddOption(GroupIdOption);
        AddOption(TimeZoneOption);
        AddOption(AllowedLatenessOption);
        AddOption(CompactionHourBatchSizeOption);
        AddOption(CompactionParallelismOption);
        AddOption(BatchMetadataRetentionDaysOption);
    }

    public Option<string> TopicOption { get; } = new("--topic", "Kafka source topic represented by the pending segments");
    public Option<string> GroupIdOption { get; } = new("--group-id", "Kafka consumer group represented by the pending segments");
    public Option<string> TimeZoneOption { get; } = new("--time-zone", "IANA time zone used for legacy controller-local timestamps");
    public Option<int> AllowedLatenessOption { get; } = new("--allowed-lateness-minutes", "Delay after a local hour closes before timing-plan finalization");
    public Option<int> CompactionHourBatchSizeOption { get; } = new("--compaction-hour-batch-size", "Maximum location/device/hour keys selected per page");
    public Option<int> CompactionParallelismOption { get; } = new("--compaction-parallelism", "Maximum location/device/hour merges performed concurrently");
    public Option<int> BatchMetadataRetentionDaysOption { get; } = new("--batch-metadata-retention-days", "Days to retain applied Kafka batch audit metadata");

    public void BindCommandOptions(HostBuilderContext host, IServiceCollection services)
    {
        services.AddOptions<KafkaEventLoggingConfiguration>()
            .Bind(host.Configuration.GetSection(nameof(KafkaEventLoggingConfiguration)))
            .Configure<BindingContext>((options, binding) =>
            {
                SetIfExplicit(binding, TopicOption, value => options.Topic = value);
                SetIfExplicit(binding, GroupIdOption, value => options.GroupId = value);
                SetIfExplicit(binding, TimeZoneOption, value => options.TimeZone = value);
                SetIfExplicit(binding, AllowedLatenessOption, value => options.AllowedLatenessMinutes = value);
                SetIfExplicit(binding, CompactionHourBatchSizeOption, value => options.CompactionHourBatchSize = value);
                SetIfExplicit(binding, CompactionParallelismOption, value => options.CompactionParallelism = value);
                SetIfExplicit(binding, BatchMetadataRetentionDaysOption, value => options.BatchMetadataRetentionDays = value);
            })
            .ValidateDataAnnotations()
            .Validate(options => IsKnownTimeZone(options.TimeZone), "TimeZone must be a time-zone identifier recognized by this host.")
            .ValidateOnStart();

        services.AddOptions<DeviceEventLoggingConfiguration>()
            .Bind(host.Configuration.GetSection(nameof(DeviceEventLoggingConfiguration)))
            .Configure<IOptions<KafkaEventLoggingConfiguration>>((options, kafka) =>
                options.SignalTimingPlanOffsetHours = kafka.Value.SignalTimingPlanOffsetHours);
        services.AddSingleton<KafkaEventSegmentCodec>();
        services.AddSingleton<KafkaEventCompactor>();
        services.AddHostedService<KafkaEventCompactionHostedService>();
    }
}
