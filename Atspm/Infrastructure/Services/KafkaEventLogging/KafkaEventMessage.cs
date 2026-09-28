#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

/// <summary>
/// Kafka metadata and UTF-8 content for one event message.
/// </summary>
public sealed record KafkaEventMessage(
    string Topic,
    int Partition,
    long Offset,
    string? Key,
    string? Value,
    DateTimeOffset ReceivedUtc);

/// <summary>
/// Validated Kafka event content. Source payloads are released after classification;
/// discarded records retain only metadata and disposition until the batch is checkpointed.
/// </summary>
public sealed record KafkaMappedEvent(
    string Topic,
    int Partition,
    long Offset,
    string? MessageKey,
    string? MessageValue,
    DateTimeOffset ReceivedUtc,
    Data.Enums.KafkaEventDisposition Disposition,
    string? RejectionReason,
    string? LocationIdentifier,
    int? DeviceId,
    DateTimeOffset? EventTimestampUtc,
    DateTime? EventTimestampLocal,
    DateTime? EventHourStart,
    int? UtcOffsetMinutes,
    short? EventCode,
    short? EventParam)
{
    public bool IsAccepted => Disposition == Data.Enums.KafkaEventDisposition.Accepted;

    public Data.Models.EventLogModels.IndianaEvent ToIndianaEvent() => new()
    {
        LocationIdentifier = LocationIdentifier!,
        Timestamp = EventTimestampLocal!.Value,
        EventCode = EventCode!.Value,
        EventParam = EventParam!.Value
    };
}

/// <summary>
/// Kafka-backed ATSPM device resolved for a signal key.
/// </summary>
public sealed record KafkaSignalDevice(
    string LocationIdentifier,
    int DeviceId,
    bool IsEnabled);

/// <summary>
/// Resolves a canonical Kafka key to its configured pseudo-device.
/// </summary>
public interface IKafkaSignalDeviceResolver
{
    ValueTask<KafkaSignalDevice?> FindAsync(string locationIdentifier, CancellationToken cancellationToken);
}
