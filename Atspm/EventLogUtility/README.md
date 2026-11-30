# EventLogUtility Kafka ingestion

Kafka event logging uses two separate commands. `kafka` is a continuously running consumer that persists short-lived compressed segments. `kafka-compact` is a finite command that merges those segments into the existing hourly `CompressedEventLogs<IndianaEvent>` rows and exits.

The physical-device `log` command and its 15-minute schedule are unchanged. Kafka pseudo-devices are excluded from that command.

## Prerequisites

- PostgreSQL must be the configured `EventLogContext` provider, and the `AddKafkaEventStaging` migration must be applied. It includes topic identity and checkpoint generations. The staging tables are `KafkaIngestionCheckpoint`, `KafkaIngestionBatch`, `KafkaEventSegment`, and `KafkaCompressedHourState`.
- Import the current CFL first. It creates one stable pseudo-device named `KAFKA-{LocationIdentifier}` per signal, including locations with incomplete approach/detector configuration. The device must be active and have logging enabled; approaches and detectors can be configured later without blocking raw event collection.
- The Kafka source topic must exist and be reachable over plaintext. Start with 48 partitions and 24-hour raw-event retention (`retention.ms=86400000`).
- Producers must key every event by its exact seven-byte `LocationIdentifier`, such as `SEM1005`. This key keeps each location ordered within a Kafka partition.
- The UTF-8 message value must be JSON containing integer `timestamp`, `code`, and `param` properties. `timestamp` is Unix epoch milliseconds in UTC; `code` and `param` must fit signed 16-bit integers.
- The configured IANA time zone must match the signals' controller-local time. DST fall-back instants intentionally share the same legacy local hourly row.
- Use one stable consumer group across all replicas and a unique client ID per process. When `ClientId` is omitted, the default includes the machine name and process ID.
- No dead-letter topic is used. Topic auto-creation is disabled. The consumer reads the existing source topic and commits group offsets; it does not publish event messages.

The separate `KakfaBusRunner` project and its `SampleEventWorker.cs` can be used for later load and throughput testing. No load generator is included in this repository.

## Continuous consumer

Run four replicas initially, all with the same group and different client IDs:

```text
EventLogUtility kafka --bootstrap-servers kafka1:9092,kafka2:9092 --topic decoded-events --group-id atspm-event-log-utility --client-id event-log-utility-01 --time-zone America/New_York
```

Automatic Kafka offset commit and storage are disabled. Each replica buffers events by Kafka partition and flushes after 60 seconds, 50,000 partition messages, or the configured total bounded capacity. A flush transaction locks the partition checkpoint, verifies contiguous offsets, inserts compressed location/device/hour segments plus batch metadata, and advances the database checkpoint. The Kafka offset is committed only after that transaction succeeds.

Runtime errors are retried without stopping the consumer. Assignments resume from the database checkpoint when available; after retention loss or topic recreation they resume automatically from the earliest retained data and log the gap. Batch generations preserve older data when offsets are reused. Historical backfill is a separate manual process. See [Kafka recovery](KAFKA_RECOVERY.md). Unknown-device and invalid records are discarded; disabled/inactive devices are intentional skips. Accepted segments, aggregate batch counts, and the checkpoint past all classified records are committed in one PostgreSQL transaction. Discarded payloads are neither stored nor logged. Previously skipped records are not replayed when a device is enabled. The device cache refreshes periodically (60 seconds by default): enablement affects records mapped after that refresh, including older retained records encountered during catch-up, rather than imposing an event-timestamp cutoff.

Useful options include:

```text
--segment-max-messages 50000
--segment-flush-seconds 60
--bounded-capacity 50000
--device-cache-refresh-seconds 60
```

## Scheduled compaction

Schedule this one-shot command at `:00`, `:15`, `:30`, and `:45` each hour:

```text
EventLogUtility kafka-compact --topic decoded-events --group-id atspm-event-log-utility --time-zone America/New_York --compaction-parallelism 4
```

The command acquires a non-blocking PostgreSQL advisory lock. If an earlier run is still active, it logs a warning and exits successfully. It captures a segment high-watermark at startup, so segments arriving during the run wait for the next invocation.

Each location/device/hour is processed in its own transaction. The compactor reads that hour's compressed row once, merges and deduplicates with `IndianaEvent` equality, sorts by timestamp/code/parameter, writes the hourly row at most once, and deletes the applied segments atomically. New events for finalized or historical hours repair their original hourly row; they are not limited to a one-day query window.

Timing-plan processing becomes eligible five minutes after an hour ends, normally on the `:15` invocation. A later segment causes timing-plan processing to rerun only when it contains a coordination-pattern-change event.

Applied segment rows are deleted immediately. Checkpoints are retained indefinitely. Empty batch metadata is deleted after seven days. Therefore, the staging tables do not retain a raw event per message and are not queried by a rolling 15-minute timestamp range.

## Operational checks

- Warn when Kafka event age reaches 12 hours and alert critically at 18 hours; the source retention is only 24 hours.
- Alert when the oldest segment exceeds 30 minutes, compaction lasts longer than 12 minutes, or scheduled invocations repeatedly overlap.
- Monitor Kafka consumer lag and logs for checkpoint age, persisted segment/message counts, accepted, skipped-disabled, and discarded counts by reason, segment backlog age/count, compaction duration, compressed-hour upserts, and late repairs.
- Keep consumer memory bounded. If PostgreSQL slows down, ingestion pauses while a partition batch is persisted rather than continuing to accumulate messages.
- Confirm intended source locations have active, logging-enabled Kafka pseudo-devices. Summary logs report counts per successful persisted batch, without device IDs, keys, or message payloads. For schema compatibility, the existing batch `RejectedCount` includes both skipped-disabled and discarded records. Detailed reason counts are operational logs/metrics, not per-message database rows.

The same signals are emitted as .NET metrics under the `Utah.Udot.Atspm.KafkaEventLogging` meter for a `MeterListener` or OpenTelemetry exporter.

All values can be supplied through `KafkaEventLoggingConfiguration`, environment variables such as `KafkaEventLoggingConfiguration__BootstrapServers`, or the command-line options above.

The legacy `--dead-letter-topic` option and `DeadLetterTopic` configuration field are accepted but ignored for upgrade compatibility. Database, mapping dependency, and Kafka failures are retried without advancing an uncommitted batch; they are not classified as discardable input. No new schema migration is needed for this discard policy.
