using Microsoft.Extensions.Options;
using System;
using System.Threading;
using System.Threading.Tasks;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Infrastructure.Configuration;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaEventMessageMapperTests
{
    [Fact]
    public async Task MapAsync_ConvertsEpochMillisecondsToConfiguredLocalWallTime()
    {
        var mapper = CreateMapper();
        var result = await mapper.MapAsync(
            Message("{\"timestamp\":1786556837100,\"code\":49,\"param\":4}"),
            CancellationToken.None);

        Assert.Equal(KafkaEventDisposition.Accepted, result.Disposition);
        Assert.Equal(new DateTimeOffset(2026, 8, 12, 17, 47, 17, 100, TimeSpan.Zero), result.EventTimestampUtc);
        Assert.Equal(new DateTime(2026, 8, 12, 13, 47, 17, 100, DateTimeKind.Unspecified), result.EventTimestampLocal);
        Assert.Equal(new DateTime(2026, 8, 12, 13, 0, 0, DateTimeKind.Unspecified), result.EventHourStart);
        Assert.Equal(-240, result.UtcOffsetMinutes);
        Assert.Equal((short)49, result.EventCode!.Value);
        Assert.Equal((short)4, result.EventParam!.Value);
        Assert.Equal(42, result.DeviceId);
        Assert.Null(result.MessageKey);
        Assert.Null(result.MessageValue);
    }

    [Fact]
    public async Task MapAsync_FallBackInstantsShareLegacyHourButRetainOffsets()
    {
        var mapper = CreateMapper();
        var firstTimestamp = new DateTimeOffset(2025, 11, 2, 5, 30, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();
        var secondTimestamp = new DateTimeOffset(2025, 11, 2, 6, 30, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();

        var first = await mapper.MapAsync(Message(Payload(firstTimestamp)), CancellationToken.None);
        var second = await mapper.MapAsync(Message(Payload(secondTimestamp), 2), CancellationToken.None);

        Assert.Equal(first.EventTimestampLocal, second.EventTimestampLocal);
        Assert.Equal(first.EventHourStart, second.EventHourStart);
        Assert.Equal(-240, first.UtcOffsetMinutes);
        Assert.Equal(-300, second.UtcOffsetMinutes);
    }

    [Fact]
    public async Task MapAsync_RejectsUnknownSignalWithoutDiscardingKafkaIdentity()
    {
        var mapper = CreateMapper(new FakeResolver(null));
        var result = await mapper.MapAsync(Message(Payload(1786556837100)), CancellationToken.None);

        Assert.Equal(KafkaEventDisposition.UnknownLocation, result.Disposition);
        Assert.Equal("events", result.Topic);
        Assert.Equal(0, result.Partition);
        Assert.Equal(1, result.Offset);
        Assert.Equal("SEM1005", result.LocationIdentifier);
    }

    [Theory]
    [InlineData("SEM-1005")]
    [InlineData("ABC")]
    [InlineData("")]
    public async Task MapAsync_RejectsKeysThatAreNotExactlySevenUtf8Bytes(string key)
    {
        var mapper = CreateMapper();
        var result = await mapper.MapAsync(Message(Payload(1786556837100), key: key), CancellationToken.None);

        Assert.Equal(KafkaEventDisposition.InvalidKey, result.Disposition);
    }

    [Theory]
    [InlineData("{\"timestamp\":-1,\"code\":49,\"param\":4}")]
    [InlineData("{\"timestamp\":1786556837100,\"code\":40000,\"param\":4}")]
    [InlineData("not-json")]
    [InlineData("{\"timestamp\":\"123\",\"code\":49,\"param\":4}")]
    [InlineData("{\"timestamp\":1786556837100,\"code\":null,\"param\":4}")]
    [InlineData("{\"timestamp\":1786556837100,\"code\":49,\"param\":{}}")]
    [InlineData("{\"timestamp\":1786556837100,\"code\":[],\"param\":4}")]
    [InlineData("{\"timestamp\":true,\"code\":49,\"param\":4}")]
    public async Task MapAsync_RejectsInvalidPayloads(string payload)
    {
        var mapper = CreateMapper();
        var result = await mapper.MapAsync(Message(payload), CancellationToken.None);

        Assert.NotEqual(KafkaEventDisposition.Accepted, result.Disposition);
        Assert.NotNull(result.RejectionReason);
        Assert.Null(result.MessageKey);
        Assert.Null(result.MessageValue);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MapAsync_DiscardsUnknownOrDisabledPayloads(bool knownDevice)
    {
        var mapper = CreateMapper(new FakeResolver(knownDevice
            ? new KafkaSignalDevice("SEM1005", 42, false) : null));
        var result = await mapper.MapAsync(Message(Payload(1786556837100)), CancellationToken.None);
        Assert.Equal(knownDevice ? KafkaEventDisposition.DisabledDevice : KafkaEventDisposition.UnknownLocation, result.Disposition);
        Assert.Null(result.MessageKey);
        Assert.Null(result.MessageValue);
        Assert.Null(result.EventCode);
        Assert.Equal(1, result.Offset);
    }

    [Theory]
    [InlineData(0UL)]
    [InlineData(18446744073709551615UL)]
    public async Task MapAsync_RejectsUnsupportedTimestamps(ulong timestamp)
    {
        var result = await CreateMapper().MapAsync(
            Message($"{{\"timestamp\":{timestamp},\"code\":49,\"param\":4}}"),
            CancellationToken.None);
        Assert.Equal(KafkaEventDisposition.InvalidTimestamp, result.Disposition);
    }

    private static KafkaEventMessageMapper CreateMapper(IKafkaSignalDeviceResolver? resolver = null)
    {
        var options = Options.Create(new KafkaEventLoggingConfiguration
        {
            TimeZone = "America/New_York",
            EarliestAcceptedTimestampUtc = new DateTimeOffset(1980, 1, 1, 0, 0, 0, TimeSpan.Zero),
            MaximumFutureSkewMinutes = 5
        });
        return new KafkaEventMessageMapper(
            resolver ?? new FakeResolver(new KafkaSignalDevice("SEM1005", 42, true)),
            options);
    }

    private static KafkaEventMessage Message(string value, long offset = 1, string key = "SEM1005") =>
        new("events", 0, offset, key, value, DateTimeOffset.UtcNow);

    private static string Payload(long timestamp) =>
        $"{{\"timestamp\":{timestamp},\"code\":49,\"param\":4}}";

    private sealed class FakeResolver(KafkaSignalDevice? device) : IKafkaSignalDeviceResolver
    {
        public ValueTask<KafkaSignalDevice?> FindAsync(string locationIdentifier, CancellationToken cancellationToken) =>
            ValueTask.FromResult(device);
    }
}
