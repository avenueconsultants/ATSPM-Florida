#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.Extensions.Options;
using System.Text;
using System.Text.Json;
using Utah.Udot.Atspm.Data.Enums;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

/// <summary>
/// Validates a Kafka wire message and normalizes its UTC timestamp to controller-local time.
/// </summary>
public sealed class KafkaEventMessageMapper
{
    private readonly IKafkaSignalDeviceResolver _deviceCache;
    private readonly KafkaEventLoggingConfiguration _options;
    private readonly TimeZoneInfo _timeZone;

    public KafkaEventMessageMapper(
        IKafkaSignalDeviceResolver deviceCache,
        IOptions<KafkaEventLoggingConfiguration> options)
    {
        _deviceCache = deviceCache;
        _options = options.Value;
        _timeZone = TimeZoneInfo.FindSystemTimeZoneById(_options.TimeZone);
    }

    public async Task<KafkaMappedEvent> MapAsync(KafkaEventMessage message, CancellationToken cancellationToken)
    {
        var mapped = Create(message);

        if (string.IsNullOrEmpty(message.Key) ||
            message.Key.Length != 7 ||
            Encoding.UTF8.GetByteCount(message.Key) != 7)
        {
            return Reject(mapped, KafkaEventDisposition.InvalidKey, "The message key must be exactly seven UTF-8 bytes.");
        }

        mapped = mapped with { LocationIdentifier = message.Key };
        var device = await _deviceCache.FindAsync(message.Key, cancellationToken);
        if (device is null)
        {
            return Reject(mapped, KafkaEventDisposition.UnknownLocation, "No Kafka device is configured for the message key.");
        }

        mapped = mapped with { DeviceId = device.DeviceId };
        if (!device.IsEnabled)
        {
            return Reject(mapped, KafkaEventDisposition.DisabledDevice, "The Kafka device is inactive or logging is disabled.");
        }

        if (!TryReadPayload(message.Value, out var timestamp, out var code, out var param, out var reason))
        {
            return Reject(mapped, KafkaEventDisposition.InvalidPayload, reason);
        }

        if (code > (ulong)short.MaxValue || param > (ulong)short.MaxValue)
        {
            return Reject(mapped, KafkaEventDisposition.ValueOutOfRange, "code and param must fit in the existing signed 16-bit event schema.");
        }

        DateTimeOffset eventUtc;
        try
        {
            if (timestamp > long.MaxValue)
            {
                throw new ArgumentOutOfRangeException(nameof(timestamp));
            }

            eventUtc = DateTimeOffset.FromUnixTimeMilliseconds((long)timestamp);
        }
        catch (ArgumentOutOfRangeException)
        {
            return Reject(mapped, KafkaEventDisposition.InvalidTimestamp, "timestamp is outside the supported Unix-millisecond range.");
        }

        if (eventUtc < _options.EarliestAcceptedTimestampUtc ||
            eventUtc > DateTimeOffset.UtcNow.AddMinutes(_options.MaximumFutureSkewMinutes))
        {
            return Reject(mapped, KafkaEventDisposition.InvalidTimestamp, "timestamp is outside the configured accepted range.");
        }

        var local = TimeZoneInfo.ConvertTime(eventUtc, _timeZone);
        var localTimestamp = DateTime.SpecifyKind(local.DateTime, DateTimeKind.Unspecified);
        return mapped with
        {
            EventTimestampUtc = eventUtc,
            EventTimestampLocal = localTimestamp,
            EventHourStart = new DateTime(
                localTimestamp.Year,
                localTimestamp.Month,
                localTimestamp.Day,
                localTimestamp.Hour,
                0,
                0,
                DateTimeKind.Unspecified),
            UtcOffsetMinutes = checked((int)local.Offset.TotalMinutes),
            EventCode = (short)code,
            EventParam = (short)param,
            MessageKey = null,
            MessageValue = null,
            Disposition = KafkaEventDisposition.Accepted,
            RejectionReason = null
        };
    }

    private static bool TryReadPayload(
        string? value,
        out ulong timestamp,
        out ulong code,
        out ulong param,
        out string reason)
    {
        timestamp = code = param = 0;
        reason = "The message value must be a JSON object containing unsigned integer timestamp, code, and param fields.";
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        try
        {
            using var document = JsonDocument.Parse(value);
            var root = document.RootElement;
            return root.ValueKind == JsonValueKind.Object &&
                   root.TryGetProperty("timestamp", out var timestampElement) && timestampElement.ValueKind == JsonValueKind.Number && timestampElement.TryGetUInt64(out timestamp) &&
                   root.TryGetProperty("code", out var codeElement) && codeElement.ValueKind == JsonValueKind.Number && codeElement.TryGetUInt64(out code) &&
                   root.TryGetProperty("param", out var paramElement) && paramElement.ValueKind == JsonValueKind.Number && paramElement.TryGetUInt64(out param);
        }
        catch (JsonException)
        {
            reason = "The message value is not valid JSON.";
            return false;
        }
    }

    private static KafkaMappedEvent Create(KafkaEventMessage message) => new(
        message.Topic,
        message.Partition,
        message.Offset,
        message.Key,
        message.Value,
        message.ReceivedUtc,
        KafkaEventDisposition.InvalidPayload,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null,
        null);

    private static KafkaMappedEvent Reject(
        KafkaMappedEvent mapped,
        KafkaEventDisposition disposition,
        string reason)
    {
        return mapped with
        {
            Disposition = disposition,
            MessageKey = null,
            MessageValue = null,
            RejectionReason = reason.Length <= 512 ? reason : reason[..512]
        };
    }
}
