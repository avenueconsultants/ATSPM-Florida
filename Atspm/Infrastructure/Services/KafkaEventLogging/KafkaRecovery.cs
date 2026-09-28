namespace Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;

public sealed class KafkaRecoveryRequiredException(string message) : InvalidOperationException(message);

public static class KafkaRecovery
{
    public static long ResumeOffset(long? checkpoint, string? savedTopicId, string topicId,
        long low, long high, bool startAtLatest)
    {
        if (string.IsNullOrWhiteSpace(topicId))
            throw new KafkaRecoveryRequiredException("Kafka did not supply a topic ID; ingestion cannot verify source identity.");
        if (low < 0 || high < low) throw new KafkaRecoveryRequiredException("Kafka returned invalid partition watermarks.");
        if (checkpoint is null) return startAtLatest ? high : low;
        // The service's job is to keep ingesting. If continuity was lost, resume
        // from the earliest retained record; historical backfill is separate.
        if ((savedTopicId is not null && savedTopicId != topicId) || checkpoint < low || checkpoint > high)
            return low;
        return checkpoint.Value;
    }

    public static TimeSpan RetryDelay(int failures) =>
        TimeSpan.FromSeconds(Math.Min(30, Math.Pow(2, Math.Clamp(failures - 1, 0, 5))));
}

public interface IKafkaBatchWriter
{
    Task<long> PreparePartitionAsync(string topic, int partition, string topicId, long low, long high, CancellationToken cancellationToken);
    Task<KafkaBatchPersistResult> PersistAsync(IReadOnlyList<KafkaMappedEvent> messages, CancellationToken cancellationToken);
}
