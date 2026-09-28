using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Infrastructure.Configuration;
using Utah.Udot.Atspm.Infrastructure.Services.HostedServices;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaDiscardTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MixedBatchAdvancesOnlyAfterPersistenceAndReportsCountsWithoutPayloads(bool failFirstWrite)
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var partition = new TopicPartition("events", 0);
        var timestamp = DateTimeOffset.UtcNow.AddMinutes(-1).ToUnixTimeMilliseconds();
        var valid = $"{{\"timestamp\":{timestamp},\"code\":82,\"param\":4}}";
        var inputs = new[]
        {
            ("SEM1005", valid), ("SEM1006", valid), ("ZZZ9999", valid),
            ("bad", valid), ("SEM1005", "private-invalid-payload"),
            ("SEM1005", "{\"timestamp\":0,\"code\":82,\"param\":4}"),
            ("SEM1005", $"{{\"timestamp\":{timestamp},\"code\":40000,\"param\":4}}"),
            ("SEM1005", valid)
        };
        var expected = new[] { KafkaEventDisposition.Accepted, KafkaEventDisposition.DisabledDevice,
            KafkaEventDisposition.UnknownLocation, KafkaEventDisposition.InvalidKey,
            KafkaEventDisposition.InvalidPayload, KafkaEventDisposition.InvalidTimestamp,
            KafkaEventDisposition.ValueOutOfRange, KafkaEventDisposition.Accepted };
        var resolver = new Mock<IKafkaSignalDeviceResolver>();
        resolver.Setup(r => r.FindAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns((string key, CancellationToken _) => ValueTask.FromResult(key switch
            {
                "SEM1005" => new KafkaSignalDevice(key, 42, true),
                "SEM1006" => new KafkaSignalDevice(key, 43, false),
                _ => null
            }));
        long checkpoint = 0;
        var attempts = 0;
        var writer = new Mock<IKafkaBatchWriter>();
        writer.Setup(w => w.PreparePartitionAsync("events", 0, "topic-A", 0, inputs.Length, It.IsAny<CancellationToken>()))
            .Returns(() => Task.FromResult(checkpoint));
        writer.Setup(w => w.PersistAsync(It.IsAny<IReadOnlyList<KafkaMappedEvent>>(), It.IsAny<CancellationToken>()))
            .Returns((IReadOnlyList<KafkaMappedEvent> batch, CancellationToken _) =>
            {
                Assert.Equal(expected, batch.Select(m => m.Disposition));
                Assert.All(batch, m => { Assert.Null(m.MessageKey); Assert.Null(m.MessageValue); });
                Assert.Equal(new short[] { 82, 82 }, batch.Where(m => m.IsAccepted).Select(m => m.EventCode!.Value));
                if (++attempts == 1 && failFirstWrite) throw new TimeoutException("Database unavailable");
                checkpoint = batch[^1].Offset + 1;
                return Task.FromResult(new KafkaBatchPersistResult(checkpoint, 2, 6, 1, 100)
                {
                    DispositionCounts = batch.GroupBy(m => m.Disposition).ToDictionary(g => g.Key, g => g.Count())
                });
            });
        var factory = new Mock<IKafkaConsumerFactory>();
        var consumers = new List<Mock<IConsumer<byte[], byte[]>>>();
        factory.Setup(f => f.TopicIdAsync(It.IsAny<CancellationToken>())).ReturnsAsync("topic-A");
        factory.Setup(f => f.Create(It.IsAny<Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>>>(),
            It.IsAny<Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>>>()))
            .Returns((Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>> assigned,
                Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>> revoked) =>
            {
                var consumer = new Mock<IConsumer<byte[], byte[]>>();
                consumers.Add(consumer);
                consumer.Setup(c => c.QueryWatermarkOffsets(partition, It.IsAny<TimeSpan>()))
                    .Returns(new WatermarkOffsets(new Offset(0), new Offset(inputs.Length)));
                var initialized = false;
                var position = 0;
                consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(() =>
                {
                    if (!initialized)
                    {
                        position = (int)assigned(consumer.Object, [partition]).Single().Offset.Value;
                        Assert.Equal(0, position); // A failed batch cannot advance the durable offset.
                        initialized = true;
                    }
                    if (position >= inputs.Length) { Thread.Sleep(10); return null; }
                    var input = inputs[position];
                    return new ConsumeResult<byte[], byte[]> { Topic = "events", Partition = 0, Offset = position++,
                        Message = new Message<byte[], byte[]> { Key = Encoding.UTF8.GetBytes(input.Item1), Value = Encoding.UTF8.GetBytes(input.Item2) } };
                });
                consumer.Setup(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()))
                    .Callback((IEnumerable<TopicPartitionOffset> offsets) =>
                    {
                        Assert.Equal(inputs.Length, checkpoint);
                        Assert.Equal(checkpoint, offsets.Single().Offset.Value);
                        stop.Cancel();
                    });
                return consumer.Object;
            });
        var options = Options.Create(new KafkaEventLoggingConfiguration
        { Topic = "events", BootstrapServers = "unused", TimeZone = "UTC", SegmentMaxMessagesPerPartition = inputs.Length });
        var logger = new CapturingLogger();
        using var service = new KafkaEventLogHostedService(logger, options,
            new KafkaEventMessageMapper(resolver.Object, options), writer.Object, factory.Object);
        await service.StartAsync(stop.Token);
        await service.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(8));
        Assert.Equal(inputs.Length, checkpoint);
        Assert.Equal(failFirstWrite ? 2 : 1, attempts);
        Assert.Equal(failFirstWrite ? 2 : 1, consumers.Count);
        if (failFirstWrite) consumers[0].Verify(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Never);
        consumers[^1].Verify(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Once);
        var summary = Assert.Single(logger.Entries.Where(e => e.StartsWith("Persisted Kafka")));
        Assert.Contains("2 accepted, 1 skipped (disabled/inactive), 1 discarded (unknown device)", summary);
        Assert.Contains("1 invalid key, 1 invalid payload, 1 invalid timestamp, 1 out-of-range", summary);
        Assert.DoesNotContain("private-invalid-payload", string.Join("\n", logger.Entries));
        Assert.DoesNotContain(valid, string.Join("\n", logger.Entries));
    }

    private sealed class CapturingLogger : ILogger<KafkaEventLogHostedService>
    {
        public ConcurrentQueue<string> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => Entries.Enqueue(formatter(state, exception));
    }
}
