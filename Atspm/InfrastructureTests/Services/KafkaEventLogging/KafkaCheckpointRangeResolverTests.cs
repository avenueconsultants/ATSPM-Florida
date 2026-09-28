using System;
using System.Linq;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaCheckpointRangeResolverTests
{
    [Fact]
    public void Resolve_NewCheckpointAcceptsWholeContiguousBatch()
    {
        var result = KafkaCheckpointRangeResolver.Resolve(null, Messages(10, 11, 12));

        Assert.Equal(10, result.ExpectedOffset);
        Assert.Equal(0, result.PendingStartIndex);
        Assert.Equal(13, result.NextOffset);
    }

    [Fact]
    public void Resolve_PartialReplaySkipsAlreadyPersistedOffsets()
    {
        var result = KafkaCheckpointRangeResolver.Resolve(12, Messages(10, 11, 12, 13));

        Assert.Equal(2, result.PendingStartIndex);
        Assert.Equal(14, result.NextOffset);
    }

    [Fact]
    public void Resolve_FullReplayDoesNotMoveCheckpointBackward()
    {
        var result = KafkaCheckpointRangeResolver.Resolve(20, Messages(10, 11, 12));

        Assert.Equal(3, result.PendingStartIndex);
        Assert.Equal(20, result.NextOffset);
    }

    [Fact]
    public void Resolve_ContinuesWhenKafkaStartsAfterDatabaseCheckpoint()
    {
        var range = KafkaCheckpointRangeResolver.Resolve(9, Messages(10, 11));
        Assert.Equal(10, range.ExpectedOffset);
        Assert.Equal(0, range.PendingStartIndex);
        Assert.Equal(12, range.NextOffset);
    }

    [Fact]
    public void Resolve_StopsOnGapInsideDeliveredBatch()
    {
        Assert.Throws<InvalidOperationException>(() =>
            KafkaCheckpointRangeResolver.Resolve(10, Messages(10, 12)));
    }

    [Fact]
    public void Resolve_StopsWhenBatchContainsMoreThanOnePartition()
    {
        var messages = Messages(10, 11);
        messages[1] = messages[1] with { Partition = 2 };

        Assert.Throws<InvalidOperationException>(() =>
            KafkaCheckpointRangeResolver.Resolve(10, messages));
    }

    private static KafkaMappedEvent[] Messages(params long[] offsets) =>
        offsets.Select(offset => new KafkaMappedEvent(
            Topic: "events",
            Partition: 1,
            Offset: offset,
            MessageKey: "SEM1005",
            MessageValue: "{}",
            ReceivedUtc: DateTimeOffset.UtcNow,
            Disposition: KafkaEventDisposition.Accepted,
            RejectionReason: null,
            LocationIdentifier: "SEM1005",
            DeviceId: 42,
            EventTimestampUtc: DateTimeOffset.UtcNow,
            EventTimestampLocal: new DateTime(2026, 8, 12, 13, 0, 0),
            EventHourStart: new DateTime(2026, 8, 12, 13, 0, 0),
            UtcOffsetMinutes: -240,
            EventCode: 49,
            EventParam: 4)).ToArray();
}
