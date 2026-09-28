using System;
using Confluent.Kafka;
using Utah.Udot.Atspm.Infrastructure.Services.KafkaEventLogging;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaRecoveryTests
{
    [Theory]
    [InlineData(false, 10)]
    [InlineData(true, 30)]
    public void NewGroupUsesExplicitInitialPolicy(bool latest, long expected) =>
        Assert.Equal(expected, KafkaRecovery.ResumeOffset(null, null, "topic-A", 10, 30, latest));

    [Fact]
    public void ExistingCheckpointOverridesLatestPolicy() =>
        Assert.Equal(20, KafkaRecovery.ResumeOffset(20, "topic-A", "topic-A", 10, 30, true));

    [Fact]
    public void ExpiredCheckpointResumesEarliestRetainedData() =>
        Assert.Equal(10, KafkaRecovery.ResumeOffset(9, null, "topic-A", 10, 30, true));

    [Fact]
    public void RecreatedTopicIsDetectedEvenWhenOffsetStillFits() =>
        Assert.Equal(0, KafkaRecovery.ResumeOffset(20, "topic-A", "topic-B", 0, 100, false));

    [Fact]
    public void TruncatedTopicCannotSilentlySkipNewMessages() =>
        Assert.Equal(0, KafkaRecovery.ResumeOffset(100, "topic-A", "topic-A", 0, 10, false));

    [Fact]
    public void LegacyCheckpointResumesAutomatically()
    {
        Assert.Equal(20, KafkaRecovery.ResumeOffset(20, null, "topic-A", 0, 30, false));
    }

    [Fact]
    public void RetryDelayIsBounded()
    {
        Assert.Equal(TimeSpan.FromSeconds(30), KafkaRecovery.RetryDelay(1000));
    }

}
