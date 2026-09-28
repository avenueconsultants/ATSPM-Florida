using System;
using System.IO;
using System.Linq;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models.EventLogModels;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaEventSegmentCodecTests
{
    private readonly KafkaEventSegmentCodec _codec = new();
    private readonly DateTime _hour = new(2026, 8, 12, 13, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public void EncodeDecode_DeduplicatesAndReturnsDeterministicOrder()
    {
        var later = Event(30_000, 82, 2);
        var firstByParameter = Event(10_000, 49, 1);
        var secondByParameter = Event(10_000, 49, 2);

        var payload = _codec.Encode(_hour, [later, secondByParameter, firstByParameter, later]);
        var decoded = _codec.Decode("SEM1005", _hour, payload);

        Assert.Equal(3, decoded.Count);
        Assert.Equal(firstByParameter, decoded[0]);
        Assert.Equal(secondByParameter, decoded[1]);
        Assert.Equal(later, decoded[2]);
    }

    [Fact]
    public void EncodeDecode_PreservesMillisecondHourBoundaries()
    {
        var first = Event(0, 1, 2);
        var last = Event(3_599_999, 3, 4);

        var decoded = _codec.Decode("SEM1005", _hour, _codec.Encode(_hour, [last, first]));

        Assert.Equal(first, decoded[0]);
        Assert.Equal(last, decoded[1]);
    }

    [Fact]
    public void Encode_RejectsEventsOutsideDeclaredHour()
    {
        Assert.Throws<InvalidDataException>(() =>
            _codec.Encode(_hour, [Event(3_600_000, 1, 1)]));
    }

    [Fact]
    public void ContainsTimingPlanEvents_DetectsOnlyCoordPatternChanges()
    {
        Assert.False(_codec.ContainsTimingPlanEvents([Event(1, 49, 1)]));
        Assert.True(_codec.ContainsTimingPlanEvents(
            [Event(1, (short)IndianaEnumerations.CoordPatternChange, 1)]));
    }

    private IndianaEvent Event(int milliseconds, short code, short parameter) => new()
    {
        LocationIdentifier = "SEM1005",
        Timestamp = _hour.AddMilliseconds(milliseconds),
        EventCode = code,
        EventParam = parameter
    };
}
