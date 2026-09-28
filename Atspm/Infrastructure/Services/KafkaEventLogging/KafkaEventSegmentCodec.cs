#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using System.IO.Compression;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models.EventLogModels;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

/// <summary>
/// Versioned binary codec for temporary location-hour Kafka segments.
/// </summary>
public sealed class KafkaEventSegmentCodec
{
    private const int Magic = 0x3147454B; // KEG1
    private const byte Version = 1;

    public bool ContainsTimingPlanEvents(IEnumerable<IndianaEvent> events) =>
        events.Any(item => item.EventCode == (short)IndianaEnumerations.CoordPatternChange);

    public byte[] Encode(DateTime eventHourStart, IEnumerable<IndianaEvent> source)
    {
        var events = source
            .Distinct()
            .OrderBy(item => item.Timestamp)
            .ThenBy(item => item.EventCode)
            .ThenBy(item => item.EventParam)
            .ToArray();

        using var output = new MemoryStream();
        using (var gzip = new GZipStream(output, CompressionLevel.Fastest, leaveOpen: true))
        using (var writer = new BinaryWriter(gzip))
        {
            writer.Write(Magic);
            writer.Write(Version);
            writer.Write(events.Length);
            foreach (var item in events)
            {
                var milliseconds = checked((int)(item.Timestamp - eventHourStart).TotalMilliseconds);
                if (milliseconds is < 0 or >= 3_600_000)
                {
                    throw new InvalidDataException("A Kafka segment event is outside its declared local hour.");
                }

                writer.Write(milliseconds);
                writer.Write(item.EventCode);
                writer.Write(item.EventParam);
            }
        }

        return output.ToArray();
    }

    public IReadOnlyList<IndianaEvent> Decode(
        string locationIdentifier,
        DateTime eventHourStart,
        byte[] payload)
    {
        using var input = new MemoryStream(payload, writable: false);
        using var gzip = new GZipStream(input, CompressionMode.Decompress);
        using var reader = new BinaryReader(gzip);
        if (reader.ReadInt32() != Magic || reader.ReadByte() != Version)
        {
            throw new InvalidDataException("The Kafka event segment payload has an unsupported format.");
        }

        var count = reader.ReadInt32();
        if (count < 0)
        {
            throw new InvalidDataException("The Kafka event segment count is invalid.");
        }

        var result = new IndianaEvent[count];
        for (var index = 0; index < count; index++)
        {
            var milliseconds = reader.ReadInt32();
            if (milliseconds is < 0 or >= 3_600_000)
            {
                throw new InvalidDataException("The Kafka event segment timestamp is outside its declared local hour.");
            }

            result[index] = new IndianaEvent
            {
                LocationIdentifier = locationIdentifier,
                Timestamp = eventHourStart.AddMilliseconds(milliseconds),
                EventCode = reader.ReadInt16(),
                EventParam = reader.ReadInt16()
            };
        }

        return result;
    }
}
