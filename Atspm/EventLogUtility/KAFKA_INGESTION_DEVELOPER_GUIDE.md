# Kafka event ingestion: software developer guide

## Purpose

This document describes the implementation of Kafka event ingestion in `EventLogUtility`. It is intended for developers who maintain, deploy, test, or extend the pipeline.

For a shorter stakeholder-focused explanation, see the [production overview](KAFKA_INGESTION_ARCHITECTURE.md).

## Architecture

Kafka ingestion is divided into two independently executed commands:

- `EventLogUtility kafka` continuously consumes Kafka records and persists temporary compressed segments.
- `EventLogUtility kafka-compact` runs on a schedule, merges pending segments into hourly ATSPM event logs, and exits.

```mermaid
flowchart TD
    P[Event producers] --> K[(Kafka source topic)]
    K --> C[Kafka consumer service]

    CFG[(ATSPM configuration DB)] --> CACHE[Signal-device cache]
    CACHE --> MAP[Message validation and mapping]
    C --> MAP
    MAP --> BUF[Per-partition mapped-event buffer]

    BUF -->|Skipped/discarded counts, no payloads| BATCH
    BUF -->|Flush partition batch| W[Kafka segment batch writer]

    W --> TX[PostgreSQL ingestion transaction]
    TX --> B[(Ingestion batch metadata)]
    TX --> S[(Compressed event segments)]
    TX --> CP[(Partition checkpoint)]
    CP -->|After DB commit| KC[Kafka offset commit]

    SCH[Quarter-hour scheduler] --> COMP[Kafka compactor]
    S --> COMP
    COMP --> H[(Hourly compressed event row)]
    COMP --> STATE[(Hour processing state)]
    H --> R[ATSPM repositories and reports]
    STATE --> PLAN[Timing-plan workflow]
```

## Kafka message contract

Each source record must have:

- a UTF-8 key containing exactly seven bytes;
- a key matching the ATSPM `LocationIdentifier` for the signal; and
- a UTF-8 JSON value containing unsigned integer `timestamp`, `code`, and `param` properties.

Example:

```json
{
  "timestamp": 1788364800123,
  "code": 82,
  "param": 4
}
```

`timestamp` is Unix epoch milliseconds in UTC. `code` and `param` must fit the existing signed 16-bit event fields. The mapper converts UTC to the configured controller-local time zone before assigning the event to an hourly record.

Validation and mapping are implemented in [KafkaEventMessageMapper.cs](../Infrastructure/Services/KafkaEventLogging/KafkaEventMessageMapper.cs).

## Main components

| Component | Responsibility |
| --- | --- |
| [`KafkaConsoleCommand`](Commands/KafkaConsoleCommand.cs) | Binds the continuous-consumer command, configuration, and dependencies. |
| [`KafkaEventLogHostedService`](../Infrastructure/Services/HostedServices/KafkaEventLogHostedService.cs) | Owns the Kafka consumer, partition buffers, flush cycle, and Kafka offset commits. |
| [`KafkaSignalDeviceCache`](../Infrastructure/Services/KafkaEventLogging/KafkaSignalDeviceCache.cs) | Periodically loads Kafka pseudo-devices from the ATSPM configuration database. |
| [`KafkaEventMessageMapper`](../Infrastructure/Services/KafkaEventLogging/KafkaEventMessageMapper.cs) | Validates source records and maps accepted records to `IndianaEvent` fields and local-hour keys. |
| [`KafkaSegmentBatchWriter`](../Infrastructure/Services/KafkaEventLogging/KafkaSegmentBatchWriter.cs) | Persists a contiguous partition batch, compressed segments, and the database checkpoint atomically. |
| [`KafkaEventSegmentCodec`](../Infrastructure/Services/KafkaEventLogging/KafkaEventSegmentCodec.cs) | Encodes and decodes temporary event segments using a versioned binary format and GZip. |
| [`KafkaCompactConsoleCommand`](Commands/KafkaCompactConsoleCommand.cs) | Binds the finite scheduled-compaction command. |
| [`KafkaEventCompactor`](../Infrastructure/Services/KafkaEventLogging/KafkaEventCompactor.cs) | Merges segments into hourly rows and coordinates finalization and timing-plan work. |

## Continuous ingestion flow

### Kafka consumer configuration

The consumer uses:

- one configured source topic;
- a stable group ID shared across replicas;
- cooperative-sticky partition assignment;
- automatic commit disabled;
- automatic offset storage disabled; and
- `earliest` or `latest` as the initial reset policy.

The application processes records sequentially within each consumer instance. Kafka can assign several partitions to one instance, but mapping and persistence still pass through the same service loop.

### Buffering and flushing

Mapped records are buffered separately for each topic partition. A partition buffer is flushed when any of these conditions is true:

- it reaches 50,000 records by default;
- its oldest buffered record has waited 60 seconds by default;
- total buffered records in the process reach the configured bounded capacity; or
- the service is shutting down.

The bounded capacity limits memory growth. While a flush is being persisted, the service does not consume another source record, which naturally applies backpressure.

### Database transaction

Every flush contains one contiguous range of offsets from one Kafka partition. The writer:

1. opens a PostgreSQL transaction;
2. takes the shared ingestion-watermark lock;
3. locks the checkpoint for the consumer-group, topic, and partition;
4. verifies the offset range against the database checkpoint;
5. skips offsets already persisted during a replay;
6. groups accepted events by location, device, and local hour;
7. creates one compressed segment for each group;
8. records accepted and rejected counts in batch metadata;
9. advances the database checkpoint; and
10. commits all changes together.

After that transaction succeeds, the hosted service commits the next Kafka offset. PostgreSQL is therefore the authoritative progress record.

## Delivery and failure behavior

The source-to-staging path provides effectively-once handling per Kafka offset through the database checkpoint. It does not use a distributed transaction between Kafka and PostgreSQL.

| Failure point | Recovery behavior |
| --- | --- |
| Before PostgreSQL commit | Kafka offset is not committed. The batch is replayed and persisted again. |
| After PostgreSQL commit but before Kafka commit | Kafka replays the records. The database checkpoint skips offsets already stored. |
| Kafka commit fails | The service logs a warning. A later replay is handled by the database checkpoint. |
| Kafka starts before the database checkpoint | Older replayed records are skipped. |
| Kafka starts after the database checkpoint | Logs the missing range and continues from the next available record; backfill is separate. |
| Topic is recreated or offsets reset | Reconciles topic identity and watermarks, advances the checkpoint generation, and resumes earliest retained data without deleting older batches. |
| Runtime dependency/processing error | Recreates the consumer and retries with delay capped at 30 seconds; bad input is counted and discarded, while infrastructure failures retry. |
| Compactor fails before its transaction commits | The hourly row and segment deletions roll back together; the group is retried later. |
| Compactor commits and then exits | The hourly row is updated and the applied segments are already deleted atomically. |

Rejected records are deliberately discarded without publication or payload storage. Disabled/inactive devices are counted as skips; unknown devices and validation failures are counted by reason. The database writer includes all newly handled offsets in its atomic batch/checkpoint transaction but creates compressed segments only for accepted records. A database failure rolls back the whole batch; it is never a discardable input error. Enabling a device does not replay records already checkpointed while disabled.

## Staging data model

Kafka ingestion requires PostgreSQL and the `AddKafkaEventStaging` migration.

| Table | Purpose | Retention behavior |
| --- | --- | --- |
| `KafkaIngestionCheckpoint` | Authoritative next offset for each consumer-group, topic, and partition. | Retained indefinitely. |
| `KafkaIngestionBatch` | Audit metadata for a contiguous persisted partition range. | Empty metadata is deleted after seven days by default. |
| `KafkaEventSegment` | Temporary compressed events for one location, device, and local hour. | Deleted after successful compaction. |
| `KafkaCompressedHourState` | Tracks compaction, finalization, late repairs, and timing-plan processing. | Retained as hourly processing state. |

The entities and indexes are defined in [EventLogContext.cs](../Data/EventLogContext.cs) and [KafkaEventStaging.cs](../Data/Models/EventLogModels/KafkaEventStaging.cs).

## Segment encoding

A staging segment stores unique events in sorted order. Before GZip compression, the format contains:

- a four-byte magic value;
- a one-byte version;
- a four-byte event count; and
- eight bytes per event: four for milliseconds within the hour, two for event code, and two for event parameter.

The compact representation reduces database row count and storage compared with persisting one relational row per Kafka record.

## Scheduled compaction

The expected production schedule is `:00`, `:15`, `:30`, and `:45` each hour.

### Job coordination

The compactor takes a non-blocking global PostgreSQL advisory lock. Only one compaction job can run at a time. If an earlier invocation is still running, the new invocation logs an overlap and exits successfully.

The job briefly takes an exclusive ingestion-watermark lock and records the highest committed segment ID. Segments created after that watermark are left for the next invocation. This gives the job a finite, stable work set while continuous ingestion continues.

### Hour-group merge

Work is grouped by location, device, and local hour. Each group is processed in its own transaction:

1. acquire the group advisory lock;
2. load pending segments up to the watermark;
3. lock and load the existing `CompressedEvents<IndianaEvent>` hourly row;
4. decode all pending segments;
5. union the new and existing events using `IndianaEvent` equality;
6. sort by timestamp, event code, and event parameter;
7. insert or replace the hourly compressed row;
8. update the hour state;
9. delete the applied segments; and
10. commit the transaction.

Late segments repair the original historical hourly row. If a late segment contains a coordination-pattern-change event, timing-plan processing is marked dirty and reruns.

### Hour finalization and timing plans

An hour becomes eligible for finalization five minutes after it closes. With the quarter-hour schedule, this normally occurs during the `:15` invocation.

Finalized hours are marked for timing-plan processing. Coordination-pattern-change events are sent through `SignalTimingPlansWorkflow`, after which the hour state is marked clean.

## Performance and scaling characteristics

### Ingestion

With the recommended initial deployment:

- Kafka has 48 partitions;
- four consumer replicas share those partitions;
- each replica has one sequential application processing loop; and
- each replica buffers at most approximately 50,000 mapped records by default.

Adding replicas increases source consumption concurrency until the consumer count reaches the partition count. It does not increase compaction concurrency.

### Report visibility

Events are durable in staging before they are visible to reports. Expected visibility is:

```text
consumer buffer delay + wait for next scheduled compaction + compaction duration
```

With the defaults, this is normally about 1–16 minutes, assuming scheduled jobs do not overlap and PostgreSQL keeps up.

### Compaction capacity

Only one compactor is active, with four hour groups processed concurrently by default. For `G` groups created during a 15-minute interval, the idealized average merge-time budget is:

```text
(900 seconds × 4 workers) / G
```

For 1,000 groups, the theoretical budget is 3.6 seconds per group. For 3,000 groups, it is 1.2 seconds. Actual available time is lower because the same job also performs selection, finalization, timing-plan processing, metrics queries, and cleanup.

The main database cost is rewriting the complete compressed hourly row. Even a small late segment requires the existing hour to be loaded, decoded, deduplicated, sorted, compressed, and written again.

## Default configuration

| Setting | Default | Meaning |
| --- | ---: | --- |
| `SegmentMaxMessagesPerPartition` | 50,000 | Record-count flush threshold for one partition. |
| `SegmentFlushSeconds` | 60 | Maximum delay before a partial partition buffer is flushed. |
| `BoundedCapacity` | 50,000 | Maximum total buffered records per consumer process. |
| `DeviceCacheRefreshSeconds` | 60 | Refresh interval for Kafka pseudo-device configuration. |
| `AllowedLatenessMinutes` | 5 | Delay after an hour closes before finalization. |
| `CompactionHourBatchSize` | 100 | Maximum number of hour keys selected per compaction page. |
| `CompactionParallelism` | 4 | Concurrent hour-group merges. |
| `BatchMetadataRetentionDays` | 7 | Retention for applied batch audit rows with no remaining segments. |
| `LagWarningHours` | 12 | Warning threshold for old Kafka records. |
| `LagCriticalHours` | 18 | Critical threshold for old Kafka records. |

Defaults are defined in [KafkaEventLoggingConfiguration.cs](../Infrastructure/Configuration/KafkaEventLoggingConfiguration.cs) and [appsettings.json](appsettings.json).

## Observability

The `Utah.Udot.Atspm.KafkaEventLogging` meter declares measurements for:

- accepted, skipped-disabled, and discarded messages by reason;
- created segment count and bytes;
- Kafka consumer lag and event age;
- database checkpoint age;
- segment backlog count, bytes, and oldest age;
- compaction duration;
- compressed-hour upserts and late repairs;
- timing-plan retries; and
- overlapping compaction invocations.

These instruments require a `MeterListener` or OpenTelemetry metrics provider in the production host. The implementation is in [KafkaEventLoggingMetrics.cs](../Infrastructure/Services/KafkaEventLogging/KafkaEventLoggingMetrics.cs).

Recommended alerts include:

- Kafka event age reaches 12 hours or 18 hours;
- oldest segment exceeds 30 minutes;
- compaction exceeds 12 minutes;
- scheduled invocations repeatedly overlap; and
- unknown-device or validation-discard counts increase unexpectedly.

## Production process layout

A complete production deployment requires:

1. a Kafka source topic with sufficient partitions and retention;
2. an agreed discard policy for unknown, disabled, and invalid inputs (no dead-letter topic);
3. multiple continuously running `EventLogUtility kafka` instances sharing one stable consumer group;
4. PostgreSQL with the staging migration applied;
5. current signal configuration containing enabled Kafka pseudo-devices;
6. a scheduler invoking `EventLogUtility kafka-compact` every 15 minutes; and
7. logging and metrics collection for the consumer and compactor processes.

Consumer instances must use unique client IDs but the same group ID, topic, time zone, and PostgreSQL database as the compactor.

## Important implementation tradeoffs

- **PostgreSQL dependency:** Advisory locks, Npgsql timestamp handling, and the staging implementation make Kafka ingestion PostgreSQL-only.
- **Single compactor:** The global job lock simplifies correctness but limits horizontal compaction scaling.
- **Sequential consumer loop:** A slow database flush pauses consumption for all partitions assigned to that instance.
- **Full-hour rewrites:** Late data is supported, but small updates still rewrite the complete hour.
- **Intentional discard:** Only accepted event data is retained. Skipped/discarded payloads cannot be recovered locally, and device enablement does not rewind checkpoints.
- **Local-time storage:** The final `IndianaEvent` stores controller-local time without the UTC offset. Repeated daylight-saving times cannot always be distinguished.
- **Exact-value deduplication:** Events with the same location, local millisecond, code, and parameter collapse into one event.
- **Finite recovery window:** Records that expire before ingestion require separate manual backfill. The consumer logs the gap and continues from retained data; see [Kafka recovery](KAFKA_RECOVERY.md).

## Testing

Current unit tests cover:

- checkpoint-range and replay resolution;
- message validation and mapping;
- segment encoding and decoding; and
- staging-model configuration.

They are located under [`InfrastructureTests/Services/KafkaEventLogging`](../InfrastructureTests/Services/KafkaEventLogging).

Before production capacity is approved, add or run end-to-end tests for:

- sustained and burst event rates;
- consumer-group rebalances;
- process failure before and after PostgreSQL commit;
- PostgreSQL outages and slow writes;
- compactor restart and overlapping schedules;
- late and historical events;
- daylight-saving transitions;
- invalid-message bursts, disabled-device skips, and mixed-batch persistence failures;
- Kafka retention loss; and
- concurrent report queries during compaction.

The external Kafka bus-runner project described in [README.md](README.md) can be used as the starting point for load generation.
