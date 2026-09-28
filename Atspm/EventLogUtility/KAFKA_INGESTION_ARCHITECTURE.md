# ATSPM event ingestion: production architecture overview

## Overview

ATSPM supports two ways to collect traffic signal events:

1. **Direct-device logging:** Every 15 minutes, the `log` job connects to configured signal devices, downloads their event files, decodes the events, and writes hourly event-log records.
2. **Kafka logging:** Signal events arrive continuously through Kafka. ATSPM stores them temporarily, then a scheduled job merges them into the same hourly event-log records every 15 minutes.

Both paths produce the same type of hourly data used by ATSPM APIs and reports. The main difference is how events reach ATSPM and when the work is performed.

## Production dataflow

```mermaid
flowchart TD
    A[Traffic signal event data]

    A -->|Controller files| B[15-minute device log job]
    B -->|Download and decode| F[(Hourly ATSPM event logs)]

    A -->|Streaming events| C[(Kafka)]
    C --> D[Continuous Kafka ingestion]
    D --> E[(Temporary event storage)]
    E --> G[15-minute Kafka processing job]
    G --> F

    F --> H[ATSPM APIs and reports]
```

## The two event collection paths

### Direct-device logging

The existing `EventLogUtility log` command is designed for traffic controllers that expose event files for download.

During each scheduled run, ATSPM:

1. selects the devices configured for logging;
2. downloads available event files;
3. decodes the controller-specific file format;
4. groups the decoded events into hourly records; and
5. saves those records to the final event-log database.

The download, decode, and database work happen as part of the same scheduled job. The workflow can process multiple devices in parallel, but it depends on each device being reachable when the job runs.

### Kafka logging

Kafka provides events as a continuous stream instead of files that ATSPM must retrieve from each controller.

Several continuously running ATSPM ingestion services share the Kafka workload. They save incoming events into temporary PostgreSQL storage. A separate scheduled job runs every 15 minutes and moves that data into the final hourly event-log records.

The Kafka path therefore separates receiving events from building the final report-ready records.

## Why Kafka uses temporary event storage

The final ATSPM event-log format is organized as one compressed record for each signal, device, event type, and hour. This format is efficient for historical reports, but it is not ideal for writing one streaming event at a time.

Without temporary storage, every Kafka event could require ATSPM to:

1. read the existing hourly record;
2. decompress its events;
3. add one new event;
4. sort and recompress the complete hour; and
5. write the hourly record again.

At a high event rate, the same hourly row would be read and rewritten many times. That would create unnecessary database work and increase contention between ingestion and reporting.

Temporary storage allows ATSPM to receive events continuously using smaller, simpler database writes. The more expensive hourly merge is performed once per scheduled processing cycle instead of once per event.

## How temporary storage works

The temporary area is not an unstructured dump of individual event rows. Incoming events are grouped into compact segments for a specific signal, device, and hour before being written to PostgreSQL.

The temporary data includes:

- **Processing checkpoints:** Record how far each Kafka partition has been saved.
- **Batch information:** Records the Kafka offset range and event counts for each saved group of messages.
- **Compressed event segments:** Store events grouped by signal, device, and hour.
- **Hourly processing state:** Tracks which hours have been merged and whether later processing is needed.

This structure makes the temporary area both a short-term event store and a recovery checkpoint. If an ingestion service restarts, it can continue from the last database checkpoint without adding the same Kafka offsets twice.

## Is the temporary data indexed?

Yes. PostgreSQL indexes are used so the scheduled job does not have to scan all temporary data every 15 minutes.

The main indexes support:

- finding the checkpoint for a Kafka consumer group, topic, and partition;
- preventing the same Kafka offset range from being stored twice;
- finding all segments for a specific signal, device, and hour; and
- finding old temporary records for monitoring and cleanup.

The most important segment index is organized by:

```text
LocationIdentifier + DeviceId + EventHourStart + SegmentId
```

This matches the way the scheduled job processes data: one signal/device/hour group at a time.

## What happens every 15 minutes

The Kafka processing job captures the set of temporary segments available when the job starts. New segments can continue arriving and wait for the next scheduled run.

For each signal/device/hour group, the job:

1. reads the existing hourly event-log record, if one exists;
2. reads the matching temporary segments using the group index;
3. combines and sorts the events;
4. writes the updated hourly record; and
5. removes the temporary segments that were successfully applied.

The final hourly update and temporary-segment removal happen together. If the database operation fails, both changes are rolled back and the same temporary segments remain available for the next run.

Events that arrive late are merged into their original historical hour during a later scheduled run.

## Why this is a reasonable design

### It separates continuous intake from report processing

Kafka ingestion can continue receiving events without repeatedly rebuilding the final hourly report records. This keeps the always-running ingestion services focused on receiving and safely storing the stream.

### It reduces writes to the final event-log table

The final hourly record is updated once for a group of new events rather than once per event. This reduces compression work, database writes, and contention on the hourly records used by reports.

### It provides reliable restart recovery

The temporary segments and database checkpoints are saved together. Kafka can replay data after a restart, while the database checkpoint prevents already-saved offsets from being stored again.

The consumer keeps retrying runtime errors. If the original position is no longer available, it logs the gap and resumes from retained Kafka data. Topic IDs and batch generations distinguish recreated topics from ordinary replay. Manual historical backfill is separate; see [Kafka recovery](KAFKA_RECOVERY.md).

### It supports late events

Temporary segments retain their signal and hour information, so a late event can be merged into the correct historical hourly record.

### It keeps the reporting model consistent

Both Kafka events and directly downloaded controller events end in the same hourly event-log structure. ATSPM reports do not need separate logic for the two sources.

## Where the design may be less effective

### It adds a second processing stage

Kafka events are safely stored quickly, but they are not visible to normal reports until the scheduled processing job updates the hourly records. This creates an expected reporting delay of approximately 1–16 minutes.

### The scheduled job must keep up

If processing takes longer than the 15-minute schedule, temporary segments accumulate and report data falls behind. PostgreSQL performance is therefore important to the overall capacity of the Kafka path.

### Temporary data uses additional storage

Events exist temporarily in the segment table while the final hourly record may already contain earlier events from the same hour. The segments are removed after a successful merge, but enough space is still needed for the normal backlog and for recovery from an outage.

### Hourly records are still rewritten

Temporary storage reduces the number of rewrites, but each scheduled merge still reads and rewrites the complete compressed hourly record. Very large hours or frequent late events can make this work expensive.

### The design depends on scheduling and monitoring

The continuous ingestion services and scheduled processing job must both be healthy. Monitoring is needed to detect Kafka delay, temporary-segment backlog, long processing runs, and stale report data.

## Direct-device and Kafka comparison

| Area | Direct-device `log` path | Kafka path |
| --- | --- | --- |
| Source | Event files downloaded from traffic controllers | Continuous event stream delivered through Kafka |
| Main process | One scheduled job every 15 minutes | Continuous ingestion plus a scheduled job every 15 minutes |
| Device connection | ATSPM connects to each controller | Producers send events to Kafka; ATSPM consumes centrally |
| Temporary PostgreSQL storage | Not used for the main event flow | Used for compressed segments and processing checkpoints |
| Final storage | Hourly compressed ATSPM event logs | The same hourly compressed ATSPM event logs |
| Typical report delay | Schedule wait plus download, decode, and save time | Up to one minute of buffering plus the next 15-minute processing run |
| Scaling focus | Number of devices downloaded and decoded in parallel | Kafka consumer capacity and scheduled database-processing capacity |
| Recovery focus | Retry device download or reprocess downloaded files | Resume from Kafka and the PostgreSQL checkpoint |
| Best fit | Controllers that provide downloadable event files | Centralized streaming integrations and higher-volume event delivery |

The two approaches are complementary. Direct-device logging performs collection and final storage in one scheduled workflow. Kafka logging receives events continuously, uses temporary storage as a buffer and recovery boundary, and then joins the same final-storage workflow on a schedule.

## Expected production timing

| Path | Expected timing |
| --- | --- |
| Direct-device logging | Events become available after the next 15-minute job downloads, decodes, and saves the controller files. |
| Kafka durable storage | Events are normally saved to temporary storage within 60 seconds of reaching Kafka. |
| Kafka report visibility | Events normally reach the hourly event log within approximately 1–16 minutes. |

Actual timing for both paths depends on event volume, controller/network response time, database performance, and the duration of each scheduled job.

## What should be monitored

### Both paths

- completion time and success of the 15-minute jobs;
- freshness of the final hourly event logs; and
- PostgreSQL CPU, storage, and query performance.

### Direct-device path

- device availability and connection failures;
- file download and decode duration; and
- the number of devices completed during each run.

### Kafka path

- Kafka consumer delay;
- the number and age of temporary segments;
- Kafka processing-job duration; and
- whether one scheduled run finishes before the next begins.

## Meeting talking points

- ATSPM already stores events as **compressed hourly records**. Each record represents a location, device, event type, and one-hour time range.

- The existing direct-device `log` job runs every 15 minutes. It downloads controller files, decodes the events, groups them by hour, and upserts the compressed hourly records.

- Kafka changes how events arrive, but it does not change the final ATSPM storage model. Kafka delivers individual events continuously instead of ATSPM downloading a file from each controller.

- We do not want to update the final compressed hourly record for every Kafka event. That would repeatedly read, decompress, modify, recompress, and write the same hour.

- The Kafka ingestion services therefore collect events briefly and write them to temporary PostgreSQL storage, normally within 60 seconds of receiving them.

- The temporary storage does not contain an unorganized dump of individual events. It contains **compressed Kafka event segments grouped by location, device, and event hour**.

- The temporary segment table is indexed by location, device, hour, and segment ID. This lets the 15-minute processing job find the required groups without scanning the complete table.

- Every 15 minutes, the Kafka processing job reads the new segments for each location and hour, combines them with the existing hourly record, removes duplicates, sorts the events, and upserts the final compressed event-log table.

- Once the hourly upsert succeeds, the applied temporary segments are deleted in the same database transaction. If it fails, the segments remain available for the next run.

- ATSPM APIs and reports continue reading the existing compressed hourly tables. They do not need separate report logic for Kafka events.

- Kafka events should normally appear in ATSPM reports within approximately **1–16 minutes**: up to one minute before temporary storage, followed by the wait for the next 15-minute processing run.

- This design reduces the number of writes to the final compressed table, keeps the continuous Kafka consumer responsive, and provides a database recovery point if a service restarts.

- The tradeoff is that Kafka events are not immediately report-visible. The temporary segment backlog and the 15-minute processing-job duration must be monitored.

- The main production capacity question is whether PostgreSQL can merge all new location/hour groups before the next 15-minute run begins.

- The direct-device and Kafka paths are complementary: one collects controller files on a schedule, while the other receives a continuous stream, but both finish in the same hourly ATSPM event-log records.

### Decisions or confirmations to request

- Is a normal report delay of up to approximately 16 minutes acceptable?
- What peak event volume and number of signals should the production design support?
- Is the proposed 24-hour Kafka retention window sufficient for outage recovery?
- What performance target should be used for the 15-minute Kafka processing job?
- Who will own alerts for Kafka delay, temporary-data backlog, scheduled-job failures, and database capacity?
- What load test must pass before production approval?

### Details to avoid leading with

- individual batch sizes and internal offset calculations;
- the exact insert and update sequence inside each database transaction;
- compression-format implementation details; and
- individual class names unless the audience asks for the developer-level design.

The meeting should stay focused on why the two paths exist, why temporary storage is useful, the expected reporting delay, and how production capacity will be validated.

## Overall assessment

The direct-device and Kafka paths solve different collection problems while preserving one reporting model.

The direct-device path is simpler because each scheduled job collects, processes, and stores device data in one workflow. The Kafka path needs temporary storage because events arrive continuously and rewriting a compressed hourly record for every event would be inefficient.

Indexed, compressed temporary segments are a reasonable compromise: they provide reliable recovery and reduce final-table writes while adding only a short reporting delay. The design remains effective as long as PostgreSQL and the scheduled Kafka processing job can clear temporary data faster than it arrives.

## Technical references

- [Software developer guide](KAFKA_INGESTION_DEVELOPER_GUIDE.md)
- [Direct-device log command](Commands/LogConsoleCommand.cs)
- [Direct-device event workflow](../Infrastructure/Workflows/DeviceEventLogWorkflow.cs)
- [Direct-device archive workflow](../Infrastructure/Workflows/ArchiveEventLogsWorkflow.cs)
- [Kafka ingestion service](../Infrastructure/Services/HostedServices/KafkaEventLogHostedService.cs)
- [Kafka temporary-segment writer](../Infrastructure/Services/KafkaEventLogging/KafkaSegmentBatchWriter.cs)
- [Kafka scheduled compactor](../Infrastructure/Services/KafkaEventLogging/KafkaEventCompactor.cs)
- [Temporary-storage entities and indexes](../Data/EventLogContext.cs)
