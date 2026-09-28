using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

public interface IKafkaConsumerFactory
{
    IConsumer<byte[], byte[]> Create(
        Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>> assigned,
        Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>> revoked);
    Task<string> TopicIdAsync(CancellationToken cancellationToken);
}

public sealed class KafkaConsumerFactory(IOptions<KafkaEventLoggingConfiguration> options,
    ILogger<KafkaConsumerFactory> logger) : IKafkaConsumerFactory
{
    private readonly KafkaEventLoggingConfiguration _options = options.Value;

    public IConsumer<byte[], byte[]> Create(
        Func<IConsumer<byte[], byte[]>, List<TopicPartition>, IEnumerable<TopicPartitionOffset>> assigned,
        Action<IConsumer<byte[], byte[]>, List<TopicPartitionOffset>> revoked) =>
        new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            ClientId = _options.ClientId,
            SecurityProtocol = SecurityProtocol.Plaintext,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AllowAutoCreateTopics = false,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
            // Reconcile an expired position with the DB checkpoint on a new
            // assignment instead of letting the client reset only its own offset.
            AutoOffsetReset = AutoOffsetReset.Error,
            ReconnectBackoffMs = 1000,
            ReconnectBackoffMaxMs = 10000,
            SocketTimeoutMs = 10000
        })
        .SetKeyDeserializer(Deserializers.ByteArray)
        .SetValueDeserializer(Deserializers.ByteArray)
        .SetPartitionsAssignedHandler(assigned)
        .SetPartitionsRevokedHandler(revoked)
        .SetPartitionsLostHandler(revoked)
        .SetErrorHandler((_, error) => logger.Log(error.IsError ? LogLevel.Error : LogLevel.Information,
            "Kafka client: {Reason}", error.Reason))
        .Build();

    public async Task<string> TopicIdAsync(CancellationToken cancellationToken)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = _options.BootstrapServers,
            SecurityProtocol = SecurityProtocol.Plaintext,
            SocketTimeoutMs = 10000
        }).Build();
        var result = await admin.DescribeTopicsAsync(TopicCollection.OfTopicNames([_options.Topic]),
            new DescribeTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) }).WaitAsync(cancellationToken);
        return result.TopicDescriptions.Single().TopicId.ToString();
    }
}
