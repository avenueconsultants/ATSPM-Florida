#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using System.CommandLine;
using System.CommandLine.Binding;
using System.CommandLine.Hosting;
using System.CommandLine.Invocation;
using Utah.Udot.Atspm.Infrastructure.Services.HostedServices;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using static Utah.Udot.Atspm.EventLogUtility.Commands.KafkaCommandOptions;

namespace Utah.Udot.Atspm.EventLogUtility.Commands;

/// <summary>
/// Runs durable, streaming event-log ingestion from one Kafka topic.
/// </summary>
public sealed class KafkaConsoleCommand : Command, ICommandOption
{
    public KafkaConsoleCommand() : base("kafka", "Stream individual signal events from Kafka into hourly ATSPM event logs")
    {
        AddOption(BootstrapServersOption);
        AddOption(TopicOption);
        AddOption(GroupIdOption);
        AddOption(ClientIdOption);
        AddOption(TimeZoneOption);
        AddOption(AutoOffsetResetOption);
        AddOption(SegmentMaxMessagesOption);
        AddOption(SegmentFlushSecondsOption);
        AddOption(BoundedCapacityOption);
        AddOption(DeviceCacheRefreshOption);
        AddOption(DeadLetterTopicOption);

        // System.CommandLine.Hosting stops the host when the command handler completes.
        // Keep this streaming command active until cancellation (for example, SIGTERM from Kubernetes).
        this.SetHandler(async (InvocationContext context) =>
        {
            var host = context.GetHost();
            await host.WaitForShutdownAsync(context.GetCancellationToken());
        });
    }

    public Option<string> BootstrapServersOption { get; } = CreateString("--bootstrap-servers", "-b", "Kafka bootstrap server list");
    public Option<string> TopicOption { get; } = CreateString("--topic", "-t", "The single decoded event-log topic");
    public Option<string> GroupIdOption { get; } = CreateString("--group-id", "-g", "Stable consumer group shared by EventLogUtility instances");
    public Option<string> ClientIdOption { get; } = CreateString("--client-id", "-c", "Kafka client identifier; this may be unique per process");
    public Option<string> TimeZoneOption { get; } = CreateString("--time-zone", "-tz", "IANA time zone used for legacy controller-local timestamps");
    public Option<string> AutoOffsetResetOption { get; } = CreateString("--auto-offset-reset", "-o", "Initial offset policy: earliest or latest");
    public Option<int> SegmentMaxMessagesOption { get; } = new("--segment-max-messages", "Maximum messages buffered per partition segment batch");
    public Option<int> SegmentFlushSecondsOption { get; } = new("--segment-flush-seconds", "Maximum seconds before a partial partition batch is persisted");
    public Option<int> BoundedCapacityOption { get; } = new("--bounded-capacity", "Maximum total messages buffered before Kafka ingestion applies backpressure");
    public Option<int> DeviceCacheRefreshOption { get; } = new("--device-cache-refresh-seconds", "Seconds between Kafka pseudo-device configuration refreshes");
    public Option<string> DeadLetterTopicOption { get; } = new("--dead-letter-topic", "Deprecated and ignored; rejected messages are discarded with aggregate counts, without publishing to Kafka");

    public void BindCommandOptions(HostBuilderContext host, IServiceCollection services)
    {
        services.AddOptions<KafkaEventLoggingConfiguration>()
            .Bind(host.Configuration.GetSection(nameof(KafkaEventLoggingConfiguration)))
            .Configure<BindingContext>((options, binding) => ApplyExplicitCommandLineValues(options, binding))
            .ValidateDataAnnotations()
            .Validate(options => !string.IsNullOrWhiteSpace(options.BootstrapServers), "BootstrapServers is required for Kafka consumption.")
            .Validate(options => IsKnownTimeZone(options.TimeZone), "TimeZone must be a time-zone identifier recognized by this host.")
            .ValidateOnStart();

        services.AddOptions<DeviceEventLoggingConfiguration>()
            .Bind(host.Configuration.GetSection(nameof(DeviceEventLoggingConfiguration)))
            .Configure<IOptions<KafkaEventLoggingConfiguration>>((options, kafka) =>
                options.SignalTimingPlanOffsetHours = kafka.Value.SignalTimingPlanOffsetHours);

        services.AddSingleton<KafkaSignalDeviceCache>();
        services.AddSingleton<IKafkaSignalDeviceResolver>(services =>
            services.GetRequiredService<KafkaSignalDeviceCache>());
        services.AddSingleton<KafkaEventMessageMapper>();
        services.AddSingleton<KafkaEventSegmentCodec>();
        services.AddSingleton<KafkaSegmentBatchWriter>();
        services.AddSingleton<IKafkaBatchWriter>(services => services.GetRequiredService<KafkaSegmentBatchWriter>());
        services.AddSingleton<IKafkaConsumerFactory, KafkaConsumerFactory>();
        services.AddHostedService<KafkaEventLogHostedService>();
    }

    private void ApplyExplicitCommandLineValues(KafkaEventLoggingConfiguration options, BindingContext binding)
    {
        SetIfExplicit(binding, BootstrapServersOption, value => options.BootstrapServers = value);
        SetIfExplicit(binding, TopicOption, value => options.Topic = value);
        SetIfExplicit(binding, GroupIdOption, value => options.GroupId = value);
        SetIfExplicit(binding, ClientIdOption, value => options.ClientId = value);
        SetIfExplicit(binding, TimeZoneOption, value => options.TimeZone = value);
        SetIfExplicit(binding, AutoOffsetResetOption, value => options.AutoOffsetReset = value);
        SetIfExplicit(binding, SegmentMaxMessagesOption, value => options.SegmentMaxMessagesPerPartition = value);
        SetIfExplicit(binding, SegmentFlushSecondsOption, value => options.SegmentFlushSeconds = value);
        SetIfExplicit(binding, BoundedCapacityOption, value => options.BoundedCapacity = value);
        SetIfExplicit(binding, DeviceCacheRefreshOption, value => options.DeviceCacheRefreshSeconds = value);
        // Accept the legacy option so older staged manifests can start this image.
        // It is deliberately ignored: this consumer never publishes rejected records.
    }

    private static Option<string> CreateString(string name, string alias, string description)
    {
        var option = new Option<string>(name, description);
        option.AddAlias(alias);
        return option;
    }
}
