using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Utah.Udot.Atspm.Infrastructure.Configuration;
using Utah.Udot.Atspm.Infrastructure.Services.HostedServices;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaConsumerRecoveryTests
{
    [Fact]
    public async Task EmptyTopicDoesNotBlockHostStartup()
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        var consumer = new Mock<IConsumer<byte[], byte[]>>();
        consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(() => { Thread.Sleep(10); return null; });
        var factory = new Mock<IKafkaConsumerFactory>();
        factory.Setup(f => f.Create(It.IsAny<Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>>>(),
            It.IsAny<Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>>>())).Returns(consumer.Object);
        var options = Options.Create(new KafkaEventLoggingConfiguration { Topic = "events", TimeZone = "UTC" });
        using var service = new KafkaEventLogHostedService(NullLogger<KafkaEventLogHostedService>.Instance, options,
            new KafkaEventMessageMapper(Mock.Of<IKafkaSignalDeviceResolver>(), options),
            Mock.Of<IKafkaBatchWriter>(), factory.Object);
        await Task.Run(() => service.StartAsync(stop.Token)).WaitAsync(TimeSpan.FromSeconds(1));
        await service.StopAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Theory]
    [InlineData("consume")]
    [InlineData("checkpoint")]
    [InlineData("database")]
    [InlineData("mapping")]
    [InlineData("ambiguous-commit")]
    [InlineData("unexpected")]
    [InlineData("authorization")]
    public async Task TransientFailureRecreatesConsumerAndResumesDurableOffset(string failure)
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var partition = new TopicPartition("events", 0);
        var factory = new Mock<IKafkaConsumerFactory>();
        var writer = new Mock<IKafkaBatchWriter>();
        var consumers = new List<Mock<IConsumer<byte[], byte[]>>>();
        var resumes = new List<long>();
        long checkpoint = 0;
        var failed = false;
        factory.Setup(f => f.TopicIdAsync(It.IsAny<CancellationToken>())).ReturnsAsync("topic-A");
        writer.Setup(w => w.PreparePartitionAsync("events", 0, "topic-A", 0, 2, It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                if (failure == "checkpoint" && !failed) { failed = true; throw new TimeoutException("DB unavailable"); }
                return Task.FromResult(checkpoint);
            });
        factory.Setup(f => f.Create(It.IsAny<Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>>>(),
                It.IsAny<Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>>>()))
            .Returns((Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>> assigned,
                Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>> revoked) =>
            {
                var consumer = new Mock<IConsumer<byte[], byte[]>>();
                consumers.Add(consumer);
                consumer.Setup(c => c.QueryWatermarkOffsets(partition, It.IsAny<TimeSpan>()))
                    .Returns(new WatermarkOffsets(new Offset(0), new Offset(2)));
                var initialized = false;
                long offset = 0;
                consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(() =>
                {
                    if (!initialized)
                    {
                        offset = assigned(consumer.Object, [partition]).Single().Offset.Value;
                        resumes.Add(offset);
                        initialized = true;
                    }
                    if (failure == "consume" && !failed) { failed = true; throw new KafkaException(new Error(ErrorCode.Local_Transport)); }
                    if (failure == "unexpected" && !failed) { failed = true; throw new InvalidOperationException("Unexpected dependency error"); }
                    if (failure == "authorization" && !failed) { failed = true; throw new KafkaException(new Error(ErrorCode.TopicAuthorizationFailed)); }
                    return new ConsumeResult<byte[], byte[]> { Topic = "events", Partition = 0, Offset = offset++,
                        Message = new Message<byte[], byte[]> { Key = System.Text.Encoding.UTF8.GetBytes("SEM1005"), Value = [] } };
                });
                return consumer.Object;
            });
        writer.Setup(w => w.PersistAsync(It.IsAny<IReadOnlyList<KafkaMappedEvent>>(), It.IsAny<CancellationToken>()))
            .Returns((IReadOnlyList<KafkaMappedEvent> messages, CancellationToken token) =>
            {
                if (!failed && failure is "database" or "ambiguous-commit")
                {
                    failed = true;
                    if (failure == "ambiguous-commit") checkpoint = messages[^1].Offset + 1;
                    throw new TimeoutException("Database connection lost");
                }
                Assert.Equal(checkpoint, messages[0].Offset);
                checkpoint = messages[^1].Offset + 1;
                stop.Cancel();
                return Task.FromResult(new KafkaBatchPersistResult(checkpoint, 0, messages.Count, 0, 0));
            });
        var options = Options.Create(new KafkaEventLoggingConfiguration { Topic = "events", BootstrapServers = "unused",
            SegmentMaxMessagesPerPartition = 1, TimeZone = "UTC" });
        var resolver = new Mock<IKafkaSignalDeviceResolver>();
        resolver.Setup(r => r.FindAsync(It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                if (failure == "mapping" && !failed) { failed = true; throw new TimeoutException("Configuration database unavailable"); }
                return ValueTask.FromResult<KafkaSignalDevice?>(null);
            });
        var mapper = new KafkaEventMessageMapper(resolver.Object, options);
        using var service = new KafkaEventLogHostedService(NullLogger<KafkaEventLogHostedService>.Instance,
            options, mapper, writer.Object, factory.Object);
        await service.StartAsync(stop.Token);
        if (service.ExecuteTask is not null) await service.ExecuteTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(failed);
        Assert.Equal(2, consumers.Count);
        Assert.Equal(failure == "ambiguous-commit" ? 2 : 1, checkpoint);
        Assert.Equal(failure == "ambiguous-commit" ? 1 : 0, resumes[^1]);
        consumers[0].Verify(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Never);
        consumers[1].Verify(c => c.Commit(It.IsAny<IEnumerable<TopicPartitionOffset>>()), Times.Once);
    }
}
