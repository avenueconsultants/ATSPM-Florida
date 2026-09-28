# Kafka consumer recovery

Once started with valid configuration, the `kafka` command keeps running through
processing and connection errors. It recreates its consumer after failures and
retries with a delay increasing from one second to at most 30 seconds. Successful
batch persistence resets that delay. Database and mapping dependency operations have finite timeouts. Rejected-message
publishing has been removed; bad input is discarded with aggregate counts. Cancellation
still shuts the service down normally.

Every partition assignment reads the PostgreSQL checkpoint. If its offset is
available in the same topic, consumption resumes there, regardless of Kafka's
last committed group offset. If retention/deletion removed that position, or
the topic was recreated/truncated, the checkpoint moves to the earliest retained
Kafka offset and ingestion continues automatically. A missing offset inside the
retained range similarly resumes at the next record Kafka delivers. Warnings
identify the previous checkpoint, available range, and topic identity change.

Historical backfill is a separate manual operation. This process prioritizes
continued ingestion; it does not wait for missing records or backfill history.
Authorization/configuration/service errors are logged and retried so corrected
dependencies can recover without restarting the process. Invalid startup options
still need correction before the host can start.

## Checkpoints and topic generations

Apply `20260815120000_AddKafkaEventStaging` before running this image. This initial
Kafka migration includes the topic ID and checkpoint generation, and includes generation in batch
offset uniqueness. A reset increments the generation transactionally, preserving
old batches while allowing reused offsets to be ingested. An older consumer
session cannot persist against a newly reset generation.

Existing checkpoints without topic IDs are bound automatically to the current
topic and reconciled with its low/high watermarks. Historical topic identity
cannot be reconstructed for those legacy checkpoints. New checkpoints record
it before ingestion begins, and identity is checked again before each batch.

The migration designer file must be included in offline source snapshots. Its
directory's `.gitignore` exception ensures EF discovers the Kafka migration.
Rolling this migration back drops all four Kafka staging tables, including pending
segments and checkpoints. Preserve a backup before rolling back.

The two unpublished Kafka migrations were consolidated for the initial release.
Development databases that already applied an earlier version must be recreated
or explicitly reconciled with this schema before use; EF will not rerun a migration
whose ID is already recorded in its history.

## Delivery behavior

The database checkpoint advances in the same transaction as its batch/segments.
If that transaction fails, uncommitted deliveries replay after reconnection. If
the commit succeeds but its acknowledgement is lost, the new session reads the
advanced database checkpoint. Kafka offset commit failures also recover from the
database. Shutdown discards uncommitted memory buffers for replay rather than
waiting indefinitely on a failed dependency.

Disabled/inactive devices are skipped; unknown devices and invalid records are
discarded. Their payloads are not retained. Accepted event segments and counts
for all newly handled records commit atomically with the checkpoint. Replayed
offsets are excluded from both new segments and summary counts. Enabling a
device does not rewind its already skipped records. Compaction continues processing
retained segments across generations. Topic recreation and retention gaps do not
delete old checkpoints' batch history or existing compressed events.

Use persistent Kafka storage and reachable advertised listeners. Monitor gap
warnings and ingestion lag so a configuration administrator can arrange manual
backfill when needed. Test restart, interruption, and retention behavior only
against isolated Kafka/PostgreSQL infrastructure.
