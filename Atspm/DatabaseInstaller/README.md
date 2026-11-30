# DatabaseInstaller

`DatabaseInstaller` is a command-line utility for applying database migrations, moving event log data, copying configuration data, and seeding test records.

## Running The Tool

Run commands from the `DatabaseInstaller` project root:

```bash
dotnet run --project DatabaseInstaller -- <command> [options]
```

Or run the built executable directly:

```bash
DatabaseInstaller.exe <command> [options]
```

Command-line arguments override values from `appsettings.json` and user secrets.

## Available Commands

| Command | Purpose |
| --- | --- |
| `update` | Apply migrations for all contexts and optionally seed the admin user |
| `transfer-config` | Copy configuration data from the ATSPM Config API into the target database |
| `transfer` | Transfer event logs from SQL Server into the current database format |
| `transfer-speed` | Transfer speed events from SQL Server into compressed event logs |
| `translate` | Translate logs from the initial compression format |
| `transfer-daily-hourly` | Convert daily compressed logs to hourly compressed logs |
| `setup-test` | Seed test data using `devices.json` |
| `copy-sql` | Copy event logs from SQL Server into PostgreSQL |
| `import-cfl-config` | Import CFL Smart Roads' flattened ATSPM location feed |
| `export-cfl-config` | Export existing ATSPM locations in the CFL feed format |

## `update`

Applies migrations for `ConfigContext`, `AggregationContext`, `EventLogContext`, and `IdentityContext`.
If `--seed-admin` is supplied, the command also seeds an admin user.

### Options

- `--config-connection`
- `--aggregation-connection`
- `--eventlog-connection`
- `--identity-connection`
- `--provider`
- `--admin-email`
- `--admin-password`
- `--admin-role`
- `--seed-admin`

### Example

```bash
dotnet run --project DatabaseInstaller -- update \
  --provider PostgreSQL \
  --config-connection "Host=localhost;Database=ATSPM-Config;Username=postgres;Password=postgres" \
  --aggregation-connection "Host=localhost;Database=ATSPM-Aggregation;Username=postgres;Password=postgres" \
  --eventlog-connection "Host=localhost;Database=ATSPM-EventLogs;Username=postgres;Password=postgres" \
  --identity-connection "Host=localhost;Database=ATSPM-Identity;Username=postgres;Password=postgres" \
  --seed-admin true \
  --admin-email admin@example.com \
  --admin-password "ChangeMe123!" \
  --admin-role Admin
```

## `transfer-config`

Imports configuration records from the ATSPM Config API into the target database.

### Options

- `--api-base-url`
- `--api-key`
- `--delete`
- `--update-locations`
- `--update-speed`

### Notes

- `--api-key` is required when importing configuration. The key is sent to the Config API in the `X-API-KEY` header.
- With only `--update-speed`, `--delete` removes only existing speed devices before importing them again. Speed products, device configurations, locations, and other device types are preserved.
- With `--update-locations`, `--delete` clears the existing target configuration before inserting new data.
- `--update-locations` imports locations and related configuration data.
- `--update-speed` imports speed devices.
- Without `--delete`, `--update-speed` preserves existing device records and IDs. Each new device is attached to the current active target version of its location. A speed device is skipped when its ID, location, or device identifier already exists; only new speed devices are inserted.
- Before inserting speed devices, the command verifies that their shared speed product and device configuration exist in the target database. Either dependency is inserted from the source when its ID is missing.

### Example

```bash
dotnet run --project DatabaseInstaller -- transfer-config \
  --api-base-url "https://atspm.udot.utah.gov/config/" \
  --api-key "<key>" \
  --update-locations true
```

## `import-cfl-config`

Imports the flattened location, approach, and detector configuration exposed by CFL Smart Roads.
The importer groups rows into ATSPM locations, phase approaches, and detectors and removes exact duplicates.
It imports locations and Kafka devices even when approach or detector configuration is incomplete, retaining
usable approaches and detectors and emitting warnings for configuration that needs manual review.

### Options

- `--url` defaults to `https://icmstat.cflsmartroads.com/api/atspm-configuration`
- `--file` reads a local JSON array instead of downloading `--url`
- `--mode` accepts `insert-only` (the default), `version`, or `update`
- `--effective-date` sets the start of inserted locations and imported location versions; the current UTC time is used by default. Existing start dates are preserved in `update` mode.
- `--agency` limits the import to an exact, case-insensitive `operating_agency` match
- `--dry-run` downloads, validates, and compares without writing
- `--strict` aborts without writing when the feed contains any validation errors. Incomplete approach/detector configuration produces warnings and does not prevent importing the location and Kafka device.

### Notes

- `insert-only` never modifies a location identifier that already exists.
- `version` skips unchanged locations and creates a new ATSPM version when mapped configuration changed.
- `update` skips unchanged locations and updates the latest active location in place when complete mapped configuration changed. It preserves the location's ID, start date, version action, devices, and matching approach/detector IDs. With complete configuration, approaches and detectors no longer present in the feed are removed from that location.
- In `version` mode, existing devices are moved to the newly created location version. In `update` mode, they remain attached to the existing location ID.
- A shared device configuration named `Kafka` is created when it does not exist and uses the `Kafka` transport protocol.
- `TransportProtocols` is stored by name. Deploy or rebuild Config API and every other configuration-database reader with the `Kafka` enum member before running the importer for the first time; older binaries cannot deserialize rows whose protocol is `Kafka`.
- One active, logging-enabled `SignalController` device is created per canonical signal with identifier `KAFKA-{LocationIdentifier}` and IP address `0.0.0.0`.
- A location does not require detectors or approaches to collect Kafka events. Missing detector channels or invalid detector phases omit the affected detectors; a valid direction and lane phase still create a detectorless approach with available speed, permissive, and pedestrian configuration. If no usable approaches remain, the location and Kafka device are still created. Channels and phases are never invented to fill missing configuration.
- Incomplete approach/detector configuration emits warnings, including `no-valid-detectors` or `no-valid-approaches`. Missing/invalid signal identifiers, identifier collisions, conflicting location identity/coordinates, and overlong location names remain validation errors that prevent that location from being imported.
- When an existing location's feed has incomplete approach/detector rows, `update` and `version` preserve its existing configuration, including manual repairs. Missing Kafka devices are still provisioned. Once the feed is complete, those modes can apply its corrected configuration normally.
- Newly enabled Kafka locations collect events encountered after the device-cache refresh, including retained events encountered during catch-up. Previously discarded events are not automatically replayed; older history requires a separate replay/backfill if still available from the source.
- Existing Kafka device identifiers are reused and moved to the latest location version without overwriting their settings.
- Existing detector tuning fields and manually assigned roles outside Basic, Advance Count, Stop Bar Presence, and Advance Presence are preserved when their generated detector identifiers or unique detector channels match. The importer recalculates its managed roles from the feed, including removing a previously imported Advance Count assignment.
- Missing signals in the source feed are never deleted or disabled.
- Detectors at zero feet receive Stop Bar Presence, and all positive-distance detectors receive Advance Presence. Within each direction, movement, and numbered lane, only the uniquely furthest positive-distance detector also receives Advance Count. A tie is left without Advance Count and produces a validation warning to prevent double counting.
- A positive-distance detector without a lane number receives Advance Presence but not Advance Count and produces a validation warning. A missing or negative stop-bar distance receives Basic detection and a validation warning. Lane-by-lane Count, speed, and other count roles are not inferred.
- The source `detector_type` is hardware, not an ATSPM metric role. `Inductive Loop`, `Video`, `Radar`, `MVDS`, and the feed's `Magnotometer` spelling are retained as detector hardware classifications. `Magnotometer` is normalized to `Magnetometer`. Hardware classifications do not alter the distance-based role assignment.
- Controller manufacturer and model create or reuse a product, firmware creates or reuses a device configuration, and each location receives a separate active physical-controller device with logging disabled.
- Primary and secondary location names are split on `&`, `@`, or the standalone word `at` (case-insensitive).
- Approach rows are separated by direction, protected phase, and movement so movements with different permissive phases are not combined. Descriptions include protected and permissive phases, for example `NWL Ph5(2)` or `NWL Ph5(O1)`. Populated approach-level phase values take precedence over blank values on other detector rows.
- `detector_phase` controls the phase approach that owns a detector. When it differs from `lane_phase` but matches `lane_phase2`, the importer uses `detector_phase`, does not treat `lane_phase2` as permissive, and emits `detector-uses-secondary-lane-phase`. When it matches neither lane phase, the detector is still assigned to `detector_phase` and `unmatched-detector-phase` flags the signal for manual review. This covers split-phase rows such as D5I-4030 without guessing that a supplemental signal head changes detector ownership.
- Pedestrian relationships use the existing approach schema. A non-1-to-1 pedestrian phase becomes a detectorless approach whose protected phase is the actual pedestrian phase; the existing `PedestrianPhaseNumber` stores the overlap value when `IsPedestrianPhaseOverlap` is true. Its description is explicitly marked `PED ONLY` and retains the concurrent vehicle phase so it can be identified during manual cleanup. For SEM-2120, detector-bearing phase 4 and detectorless phase 8 both store pedestrian overlap 5, while only phase 4 owns the vehicle detectors. Existing application behavior may treat the detectorless row as a vehicle approach until that cleanup is completed.
- Repeated pedestrian relationships are normalized. SEM-2460 produces vehicle approaches 4 and 13 plus detectorless phase 12/overlap 9 and phase 16/overlap 5 approaches concurrent with phase 4; repeated right-turn rows do not duplicate detector channel 17 or the pedestrian approaches. Because phase 4 has two different pedestrian overlaps but the existing model has one pedestrian value per approach, its pedestrian value is left empty and `multiple-pedestrian-values-for-vehicle-phase` flags the limitation instead of choosing one overlap.
- `PedsAre1to1` is enabled only when every normalized pedestrian phase matches its concurrent vehicle phase and none uses a pedestrian overlap. `PedestrianDetectors` remains empty because the feed does not provide pedestrian detector-channel assignments; detector channels are never inferred from vehicle, pedestrian, or overlap phase numbers.
- The feed does not provide enough information to universally determine whether every `lane_phase2` value describes a permissive movement or split phasing, or how suffixed values such as `4R` relate to a different `detector_phase`. These cases are imported using the detector-ownership rule above and produce review warnings rather than silent phase substitution.

### Examples

Preview an import:

```bash
dotnet run --project DatabaseInstaller -- import-cfl-config --dry-run
```

Preview a previously exported local file:

```bash
dotnet run --project DatabaseInstaller -- import-cfl-config \
  --file "cfl-atspm-configuration.json" \
  --dry-run
```

Insert new Seminole County locations only:

```bash
dotnet run --project DatabaseInstaller -- import-cfl-config \
  --agency "Seminole County"
```

Create new versions for changed locations:

```bash
dotnet run --project DatabaseInstaller -- import-cfl-config \
  --mode version \
  --effective-date "2026-08-12T00:00:00Z"
```

Update changed locations in place without creating new versions:

```bash
dotnet run --project DatabaseInstaller -- import-cfl-config \
  --mode update
```

## `export-cfl-config`

Exports the latest non-deleted version of every existing ATSPM location as the same flattened JSON array consumed by `import-cfl-config`. Each detector becomes one feed row. Locations without detectors are reported and omitted because the CFL format cannot represent them as importable locations.

The export reconstructs fields stored by ATSPM, including location names, jurisdiction, coordinates, approach direction and phases, detector channel/lane/movement/hardware, and physical-controller product/firmware metadata when available. CFL-only fields that ATSPM does not retain are emitted as `null`.

### Options

- `--output` sets the destination path and defaults to `cfl-atspm-configuration.json`
- `--agency` limits the export to an exact, case-insensitive jurisdiction-name match

### Example

```bash
dotnet run --project DatabaseInstaller -- export-cfl-config \
  --output "cfl-atspm-configuration.json"

dotnet run --project DatabaseInstaller -- import-cfl-config \
  --file "cfl-atspm-configuration.json" \
  --dry-run
```

## `transfer`

Transfers historical event logs from SQL Server into the event log store.

### Options

- `--source`
- `--start`
- `--end`
- `--device`
- `--batch`
- `--locations`

### Notes

- `--source` is the SQL Server connection string.
- `--start` and `--end` define the transfer range.
- `--device` limits the transfer to a device type id.
- `--batch` controls insert batch size.
- `--locations` accepts a comma-separated list of location identifiers.
- If `--batch` is omitted, the service uses a default batch size of `500`.

### Example

```bash
dotnet run --project DatabaseInstaller -- transfer \
  --source "Server=localhost;Database=MOE;Trusted_Connection=True;TrustServerCertificate=True" \
  --start "2024-01-01" \
  --end "2024-01-31" \
  --locations "LOC1,LOC2" \
  --batch 250
```

## `transfer-speed`

Transfers speed events from SQL Server into compressed event logs.

The command reads all speed events for one hour in a single timestamp-range query and groups them by configured location in memory. Source timestamps are used as stored; the command does not apply a UTC or local-time conversion. A failed hourly query is retried once after five seconds, then the skipped hour is logged clearly.

### Options

- `--source`
- `--start`
- `--end`

### Example

```bash
dotnet run --project DatabaseInstaller -- transfer-speed \
  --source "Server=localhost;Database=MOE;Trusted_Connection=True;TrustServerCertificate=True" \
  --start "2024-01-01" \
  --end "2024-01-31"
```

## `translate`

Translates logs from the initial compression format into the current hourly format.

### Options

- `--source`
- `--start`
- `--end`
- `--batch`
- `--device`
- `--locations`

### Example

```bash
dotnet run --project DatabaseInstaller -- translate \
  --source "Server=localhost;Database=MOE;Trusted_Connection=True;TrustServerCertificate=True" \
  --start "2024-01-01" \
  --end "2024-01-31" \
  --batch 500
```

## `transfer-daily-hourly`

Converts daily compressed logs into hourly compressed logs.

### Options

- `--source`
- `--source-table`
- `--start`
- `--end`
- `--data-type`
- `--device`
- `--batch`

### Notes

- `--source-table` defaults to `public."CompressedEvents"`.
- `--data-type` defaults to `IndianaEvent`.

### Example

```bash
dotnet run --project DatabaseInstaller -- transfer-daily-hourly \
  --source "Host=localhost;Database=ATSPM;Username=postgres;Password=postgres" \
  --source-table "public.\"CompressedEvents\"" \
  --start "2024-01-01" \
  --end "2024-01-31" \
  --data-type IndianaEvent
```

## `setup-test`

Seeds test configuration and device data using `devices.json`.

### Options

- `--location-count`
- `--device-configuration-id`
- `--protocol`

### Notes

- `--protocol` filters seeded devices by protocol.
- Supported protocol values are `ftp`, `ftps`, and `http`.

### Example

```bash
dotnet run --project DatabaseInstaller -- setup-test \
  --location-count 10 \
  --device-configuration-id 2 \
  --protocol ftp
```

## `copy-sql`

Copies rows from the source SQL Server `CompressedEvents` table into the PostgreSQL `CompressedEvents` table.

### Options

- `--source`
- `--start`
- `--end`
- `--locations`
- `--device`
- `--batch-size`
- `--resume`
- `MaxConcurrency` from `TransferCommandConfiguration`

### Notes

- This command copies the stored compressed `Data` payload directly instead of decompressing and recompressing it.
- That makes it much faster than rebuilding each hourly record from expanded events.
- `MaxConcurrency` controls how many locations are processed in parallel. The default is `2`. Start there and increase carefully.
- `--batch-size` controls how many rows are sent in each insert batch. The default is `250`.
- `--resume` builds a batched resume plan for the requested locations and date range, then skips location-days where every SQL Server source key already exists in PostgreSQL. Partial days are replayed safely because inserts use `ON CONFLICT DO NOTHING`.
- Each location worker keeps one SQL Server connection and one PostgreSQL connection open for all of its batches.
- The command reads `TransferCommandConfiguration:MaxConcurrency` and `TransferCommandConfiguration:CopyBatchSize` from `appsettings.json` or user secrets, so you can tune both without changing the command line.
- This assumes the source SQL Server database is already using the same `CompressedEvents` schema and payload format as the target PostgreSQL database.
- If you need to migrate older raw event tables instead, use `transfer` instead of `copy-sql`.

### Example

```bash
dotnet run --project DatabaseInstaller -- copy-sql \
  --source "Server=localhost;Database=ATSPM-EventLogs;Trusted_Connection=True;TrustServerCertificate=True" \
  --start "2024-01-01" \
  --end "2024-01-31" \
  --batch-size 500 \
  --resume \
  --locations "LOC1,LOC2"
```

## Configuration

`DatabaseInstaller` reads from `appsettings.json`, environment variables, and user secrets.

For `copy-sql`, the most relevant settings are:

- `TransferCommandConfiguration:Source` for the source SQL Server connection string
- `TransferCommandConfiguration:MaxConcurrency` for the number of location workers
- `TransferCommandConfiguration:CopyBatchSize` for the insert batch size
- `DatabaseConfiguration:EventLogContext` for the PostgreSQL destination connection

Useful sections:

- `ConnectionStrings` for the database contexts
- `CommandLineOptions` for `update`
- `TransferDailyToHourlyConfiguration` for `transfer-daily-hourly`
- `TransferCommandConfiguration` for `transfer`, `transfer-speed`, and `translate`
- `TransferCommandConfiguration:CopyBatchSize` for `copy-sql`
- `TransferCommandConfiguration:MaxConcurrency` for `copy-sql`
- `TransferConfigCommandConfiguration` for `transfer-config`

## Important Note

`copy-sql` is intended for moving already-compressed event log rows between compatible ATSPM event log databases. It is not the right tool for upgrading legacy raw event log tables into the compressed schema.
