#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Services/CflConfigurationMapper.cs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#endregion

using DatabaseInstaller.Models;
using System.Globalization;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models;

namespace DatabaseInstaller.Services;

public enum CflImportIssueSeverity
{
    Warning,
    Error
}

public sealed record CflImportIssue(
    CflImportIssueSeverity Severity,
    string Code,
    string? SignalId,
    string Message);

public readonly record struct CflPhase(int Number, bool IsOverlap, bool HasUnsupportedRightSuffix);

public sealed class CflMappedLocation
{
    public required Location Location { get; init; }
    public required string JurisdictionName { get; init; }
}

public sealed class CflImportPlan
{
    public int InputRowCount { get; internal set; }
    public int DistinctRowCount { get; internal set; }
    public int SkippedRowCount { get; internal set; }
    public List<CflMappedLocation> Locations { get; } = new();
    public List<CflImportIssue> Issues { get; } = new();
}

/// <summary>
/// Converts the flattened CFL configuration feed into ATSPM configuration graphs.
/// The mapper is deliberately database-independent so its validation rules can be
/// exercised without mutating a database.
/// </summary>
public sealed class CflConfigurationMapper
{
    private const string DefaultJurisdictionName = "Default Jurisdiction";
    private const string ImportNotePrefix = "Imported from CFL Smart Roads";

    public CflImportPlan Map(IEnumerable<CflAtspmConfigurationRow> sourceRows, DateTime effectiveDate)
    {
        ArgumentNullException.ThrowIfNull(sourceRows);

        var plan = new CflImportPlan();
        var rows = sourceRows.ToList();
        plan.InputRowCount = rows.Count;

        var distinctRows = rows.Distinct().ToList();
        plan.DistinctRowCount = distinctRows.Count;
        plan.SkippedRowCount = rows.Count - distinctRows.Count;

        if (plan.SkippedRowCount > 0)
        {
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Warning,
                "duplicate-rows",
                null,
                $"Removed {plan.SkippedRowCount} exact duplicate feed rows."));
        }

        foreach (var row in distinctRows.Where(row => string.IsNullOrWhiteSpace(row.SignalId)))
        {
            plan.SkippedRowCount++;
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "missing-signal-id",
                null,
                "A feed row without signal_id was skipped.");
        }

        var signalGroups = distinctRows
            .Where(row => !string.IsNullOrWhiteSpace(row.SignalId))
            .GroupBy(row => row.SignalId!.Trim(), StringComparer.OrdinalIgnoreCase)
            .OrderBy(group => group.Key, StringComparer.OrdinalIgnoreCase);

        foreach (var signalGroup in signalGroups)
        {
            MapSignalGroup(signalGroup.Key, signalGroup.ToList(), effectiveDate, plan);
        }

        return plan;
    }

    public static bool TryParsePhase(string? value, out CflPhase phase)
    {
        phase = default;
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        var normalized = value.Trim().ToUpperInvariant();
        var isOverlap = normalized.StartsWith('O');
        if (isOverlap || normalized.StartsWith('P'))
        {
            normalized = normalized[1..];
        }

        var hasRightSuffix = normalized.EndsWith('R');
        if (hasRightSuffix)
        {
            normalized = normalized[..^1];
        }

        if (!int.TryParse(normalized, NumberStyles.None, CultureInfo.InvariantCulture, out var number) || number <= 0)
        {
            return false;
        }

        phase = new CflPhase(number, isOverlap, hasRightSuffix);
        return true;
    }

    public static bool AreEquivalent(CflMappedLocation source, Location existing)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(existing);

        var existingJurisdiction = existing.Jurisdiction?.Name ?? string.Empty;
        var sourceDetectorDefaults = source.Location.Approaches
            .SelectMany(approach => approach.Detectors)
            .Where(detector => !string.IsNullOrWhiteSpace(detector.DectectorIdentifier))
            .GroupBy(detector => detector.DectectorIdentifier, StringComparer.OrdinalIgnoreCase)
            .ToDictionary(
                group => group.Key,
                group => new DetectorComparisonDefaults(
                    group.First().MovementType == MovementTypes.NA,
                    group.First().DetectionHardware == DetectionHardwareTypes.NA),
                StringComparer.OrdinalIgnoreCase);

        return string.Equals(
            Canonicalize(source.Location, source.JurisdictionName),
            Canonicalize(existing, existingJurisdiction, sourceDetectorDefaults),
            StringComparison.Ordinal);
    }

    private static void MapSignalGroup(
        string signalId,
        List<CflAtspmConfigurationRow> rows,
        DateTime effectiveDate,
        CflImportPlan plan)
    {
        if (signalId.Length > 10)
        {
            plan.SkippedRowCount += rows.Count;
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Error,
                "signal-id-too-long",
                signalId,
                $"signal_id exceeds the ATSPM 10-character limit and all {rows.Count} rows were skipped."));
            return;
        }

        var names = DistinctText(rows.Select(row => row.Name));
        var agencies = DistinctText(rows.Select(row => row.OperatingAgency));
        var coordinates = rows
            .Select(row => (row.Latitude, row.Longitude))
            .Distinct()
            .ToList();

        if (names.Count != 1 || agencies.Count > 1 || coordinates.Count != 1 ||
            !coordinates[0].Latitude.HasValue || !coordinates[0].Longitude.HasValue)
        {
            plan.SkippedRowCount += rows.Count;
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Error,
                "conflicting-location",
                signalId,
                $"The signal has conflicting or missing name, agency, or coordinate values; all {rows.Count} rows were quarantined."));
            return;
        }

        var name = names[0];
        if (name.Length > 100)
        {
            plan.SkippedRowCount += rows.Count;
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Error,
                "location-name-too-long",
                signalId,
                $"Location name exceeds the ATSPM 100-character limit; all {rows.Count} rows were quarantined."));
            return;
        }

        var preparedRows = new List<PreparedRow>();
        foreach (var row in rows)
        {
            if (TryPrepareRow(signalId, row, plan, out var preparedRow))
            {
                preparedRows.Add(preparedRow!);
            }
            else
            {
                plan.SkippedRowCount++;
            }
        }

        if (preparedRows.Count == 0)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "no-valid-detectors",
                signalId,
                "No valid detector rows remained, so the location was not created.");
            return;
        }

        var maintainingAgency = MostCommonText(rows.Select(row => row.MaintainingAgency));
        var note = string.IsNullOrWhiteSpace(maintainingAgency)
            ? ImportNotePrefix
            : $"{ImportNotePrefix}; maintaining agency: {maintainingAgency}";

        var location = new Location
        {
            LocationIdentifier = signalId,
            PrimaryName = name,
            SecondaryName = string.Empty,
            Latitude = coordinates[0].Latitude!.Value,
            Longitude = coordinates[0].Longitude!.Value,
            ChartEnabled = true,
            VersionAction = LocationVersionActions.Initial,
            Note = note,
            Start = effectiveDate,
            PedsAre1to1 = false,
            LocationTypeId = 1,
            CreatedBy = "DatabaseInstaller.import-cfl-config"
        };

        foreach (var approachGroup in preparedRows
                     .GroupBy(row => new ApproachKey(
                         row.Direction,
                         row.LanePhase.Number,
                         row.LanePhase.IsOverlap))
                     .OrderBy(group => group.Key.Direction)
                     .ThenBy(group => group.Key.ProtectedPhaseNumber)
                     .ThenBy(group => group.Key.IsProtectedOverlap))
        {
            var approach = MapApproach(signalId, approachGroup.Key, approachGroup.ToList(), effectiveDate, plan);
            if (approach.Detectors.Count > 0)
            {
                location.Approaches.Add(approach);
            }
        }

        if (location.Approaches.Count == 0)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "no-valid-approaches",
                signalId,
                "No valid approaches remained, so the location was not created.");
            return;
        }

        plan.Locations.Add(new CflMappedLocation
        {
            Location = location,
            JurisdictionName = agencies.SingleOrDefault() ?? DefaultJurisdictionName
        });
    }

    private static bool TryPrepareRow(
        string signalId,
        CflAtspmConfigurationRow row,
        CflImportPlan plan,
        out PreparedRow? preparedRow)
    {
        preparedRow = null;

        if (!row.DetectorChannel.HasValue)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "missing-detector-channel",
                signalId,
                "One or more detector rows without detector_channel were skipped.");
            return false;
        }

        if (!TryMapDirection(row.ApproachDirection, out var direction))
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "invalid-direction",
                signalId,
                $"Unsupported approach_direction '{row.ApproachDirection}' caused one or more detector rows to be skipped.");
            return false;
        }

        if (!TryParsePhase(row.LanePhase, out var lanePhase))
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "invalid-lane-phase",
                signalId,
                $"Invalid lane_phase '{row.LanePhase}' caused one or more detector rows to be skipped.");
            return false;
        }

        if (!TryParsePhase(row.DetectorPhase, out var detectorPhase))
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "invalid-detector-phase",
                signalId,
                $"Invalid detector_phase '{row.DetectorPhase}' caused one or more detector rows to be skipped.");
            return false;
        }

        if (lanePhase.Number != detectorPhase.Number)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Error,
                "phase-mismatch",
                signalId,
                "One or more rows where lane_phase and detector_phase disagree were quarantined.");
            return false;
        }

        if (lanePhase.HasUnsupportedRightSuffix || detectorPhase.HasUnsupportedRightSuffix)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "right-suffix-phase",
                signalId,
                "A phase with an R suffix was reduced to its numeric phase because ATSPM has no matching phase flag.");
        }

        CflPhase? permissivePhase = null;
        if (!string.IsNullOrWhiteSpace(row.LanePhase2))
        {
            if (TryParsePhase(row.LanePhase2, out var parsedPermissivePhase))
            {
                permissivePhase = parsedPermissivePhase;
                if (parsedPermissivePhase.HasUnsupportedRightSuffix)
                {
                    AddIssueOnce(
                        plan,
                        CflImportIssueSeverity.Warning,
                        "right-suffix-permissive-phase",
                        signalId,
                        "A permissive phase with an R suffix was reduced to its numeric phase.");
                }
            }
            else
            {
                AddIssueOnce(
                    plan,
                    CflImportIssueSeverity.Warning,
                    "invalid-permissive-phase",
                    signalId,
                    $"Invalid lane_phase2 '{row.LanePhase2}' was ignored.");
            }
        }

        CflPhase? pedestrianPhase = null;
        var pedestrianOverlap = row.PedestrianOverlap?.ToString(CultureInfo.InvariantCulture);
        var pedestrianValue = !string.IsNullOrWhiteSpace(pedestrianOverlap)
            ? pedestrianOverlap
            : row.PedestrianPhase;
        if (!string.IsNullOrWhiteSpace(pedestrianValue))
        {
            if (TryParsePhase(pedestrianValue, out var parsedPedestrianPhase))
            {
                pedestrianPhase = parsedPedestrianPhase with
                {
                    IsOverlap = row.PedestrianOverlap.HasValue
                };
            }
            else
            {
                AddIssueOnce(
                    plan,
                    CflImportIssueSeverity.Warning,
                    "invalid-pedestrian-phase",
                    signalId,
                    $"Invalid pedestrian phase '{pedestrianValue}' was ignored.");
            }
        }

        var movement = MapMovement(row.LaneType);
        if (movement == MovementTypes.NA)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "unsupported-movement",
                signalId,
                $"Unsupported lane movement '{row.LaneType}' was mapped to Unknown.");
        }

        var hardware = MapHardware(row.DetectorType);
        if (hardware == DetectionHardwareTypes.NA)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "unsupported-detector-hardware",
                signalId,
                $"Unsupported detector_type '{row.DetectorType}' was mapped to Unknown.");
        }

        preparedRow = new PreparedRow(
            row,
            direction,
            lanePhase,
            detectorPhase,
            permissivePhase,
            pedestrianPhase,
            movement,
            hardware);
        return true;
    }

    private static Approach MapApproach(
        string signalId,
        ApproachKey key,
        List<PreparedRow> rows,
        DateTime effectiveDate,
        CflImportPlan plan)
    {
        var orderedRows = rows
            .OrderBy(row => row.Source.DetectorChannel)
            .ThenBy(row => row.Source.LaneNumber)
            .ThenBy(row => row.Source.DistanceToStopBar)
            .ThenBy(row => row.Movement)
            .ToList();
        var representative = orderedRows[0];

        WarnIfApproachValuesConflict(
            signalId,
            rows,
            plan,
            row => row.Source.ApproachName?.Trim() ?? string.Empty,
            "approach-name-conflict",
            "Approach rows disagree on apporach_name; a deterministic value was selected.");
        WarnIfApproachValuesConflict(
            signalId,
            rows,
            plan,
            row => row.Source.ApproachSpeedLimit?.ToString(CultureInfo.InvariantCulture) ?? string.Empty,
            "approach-speed-conflict",
            "Approach rows disagree on approach_speedlimit; a deterministic value was selected.");
        WarnIfApproachValuesConflict(
            signalId,
            rows,
            plan,
            row => PhaseKey(row.PermissivePhase),
            "permissive-phase-conflict",
            "Approach rows disagree on lane_phase2; a deterministic value was selected.");
        WarnIfApproachValuesConflict(
            signalId,
            rows,
            plan,
            row => PhaseKey(row.PedestrianPhase),
            "pedestrian-phase-conflict",
            "Approach rows disagree on pedestrian phase; a deterministic value was selected.");

        var descriptionBase = string.IsNullOrWhiteSpace(representative.Source.ApproachName)
            ? representative.Source.ApproachDirection?.Trim() ?? key.Direction.ToString()
            : representative.Source.ApproachName.Trim();
        var phaseLabel = key.IsProtectedOverlap ? $"O{key.ProtectedPhaseNumber}" : key.ProtectedPhaseNumber.ToString(CultureInfo.InvariantCulture);

        var approach = new Approach
        {
            Description = $"{descriptionBase} {key.Direction} phase {phaseLabel}",
            Mph = representative.Source.ApproachSpeedLimit,
            ProtectedPhaseNumber = key.ProtectedPhaseNumber,
            IsProtectedPhaseOverlap = key.IsProtectedOverlap,
            PermissivePhaseNumber = representative.PermissivePhase?.Number,
            IsPermissivePhaseOverlap = representative.PermissivePhase?.IsOverlap ?? false,
            PedestrianPhaseNumber = representative.PedestrianPhase?.Number,
            IsPedestrianPhaseOverlap = representative.PedestrianPhase?.IsOverlap ?? false,
            PedestrianDetectors = null,
            TransitSignalPriorityNumber = null,
            DirectionTypeId = key.Direction,
            CreatedBy = "DatabaseInstaller.import-cfl-config"
        };

        var detectorGroups = orderedRows.GroupBy(row => new DetectorKey(
            row.Source.DetectorChannel!.Value,
            row.Source.LaneNumber,
            row.Source.DistanceToStopBar,
            row.Movement));

        foreach (var detectorGroup in detectorGroups)
        {
            var detectorRows = detectorGroup.ToList();
            if (detectorRows.Count > 1)
            {
                plan.SkippedRowCount += detectorRows.Count - 1;
                AddIssueOnce(
                    plan,
                    CflImportIssueSeverity.Warning,
                    "duplicate-detector",
                    signalId,
                    "Multiple rows resolved to the same detector identity; only one detector was created.");
            }

            var detectorRow = detectorRows[0];
            var detectorIdentifier = BuildDetectorIdentifier(signalId, key, detectorGroup.Key);
            approach.Detectors.Add(new Detector
            {
                DectectorIdentifier = detectorIdentifier,
                DetectorChannel = detectorGroup.Key.DetectorChannel,
                DistanceFromStopBar = detectorGroup.Key.DistanceToStopBar,
                MinSpeedFilter = null,
                DateAdded = effectiveDate,
                DateDisabled = null,
                LaneNumber = detectorGroup.Key.LaneNumber,
                MovementType = detectorGroup.Key.Movement,
                LaneType = LaneTypes.V,
                DetectionHardware = detectorRow.Hardware,
                DecisionPoint = null,
                MovementDelay = null,
                LatencyCorrection = 0,
                CreatedBy = "DatabaseInstaller.import-cfl-config"
            });
        }

        return approach;
    }

    private static string BuildDetectorIdentifier(string signalId, ApproachKey approach, DetectorKey detector)
    {
        var phase = approach.IsProtectedOverlap
            ? $"O{approach.ProtectedPhaseNumber}"
            : approach.ProtectedPhaseNumber.ToString(CultureInfo.InvariantCulture);
        var lane = detector.LaneNumber?.ToString(CultureInfo.InvariantCulture) ?? "NA";
        var distance = detector.DistanceToStopBar?.ToString(CultureInfo.InvariantCulture) ?? "NA";
        var identifier = $"{signalId}:{approach.Direction}:{phase}:C{detector.DetectorChannel}:L{lane}:D{distance}:{detector.Movement}";
        return identifier.Length <= 50 ? identifier : identifier[..50];
    }

    private static bool TryMapDirection(string? value, out DirectionTypes direction)
    {
        direction = value?.Trim().ToUpperInvariant() switch
        {
            "NORTHBOUND" => DirectionTypes.NB,
            "SOUTHBOUND" => DirectionTypes.SB,
            "EASTBOUND" => DirectionTypes.EB,
            "WESTBOUND" => DirectionTypes.WB,
            "NORTHEASTBOUND" => DirectionTypes.NE,
            "NORTHWESTBOUND" => DirectionTypes.NW,
            "SOUTHEASTBOUND" => DirectionTypes.SE,
            "SOUTHWESTBOUND" => DirectionTypes.SW,
            _ => DirectionTypes.NA
        };

        return direction != DirectionTypes.NA;
    }

    private static MovementTypes MapMovement(string? value) => value?.Trim().ToUpperInvariant() switch
    {
        "LEFT" => MovementTypes.L,
        "RIGHT" => MovementTypes.R,
        "THROUGH" => MovementTypes.T,
        "THROUGH RIGHT" => MovementTypes.TR,
        "LEFT THROUGH" => MovementTypes.TL,
        "LEFT THROUGH RIGHT" => MovementTypes.LTR,
        "THRU-RIGHT-LEFT" => MovementTypes.LTR,
        _ => MovementTypes.NA
    };

    private static DetectionHardwareTypes MapHardware(string? value) => value?.Trim().ToUpperInvariant() switch
    {
        "INDUCTIVE LOOP" => DetectionHardwareTypes.InductiveLoops,
        "VIDEO" => DetectionHardwareTypes.Video,
        _ => DetectionHardwareTypes.NA
    };

    private static List<string> DistinctText(IEnumerable<string?> values) => values
        .Select(value => value?.Trim())
        .Where(value => !string.IsNullOrWhiteSpace(value))
        .Select(value => value!)
        .Distinct(StringComparer.OrdinalIgnoreCase)
        .OrderBy(value => value, StringComparer.OrdinalIgnoreCase)
        .ToList();

    private static string? MostCommonText(IEnumerable<string?> values) => values
        .Select(value => value?.Trim())
        .Where(value => !string.IsNullOrWhiteSpace(value))
        .GroupBy(value => value!, StringComparer.OrdinalIgnoreCase)
        .OrderByDescending(group => group.Count())
        .ThenBy(group => group.Key, StringComparer.OrdinalIgnoreCase)
        .Select(group => group.Key)
        .FirstOrDefault();

    private static void WarnIfApproachValuesConflict(
        string signalId,
        IEnumerable<PreparedRow> rows,
        CflImportPlan plan,
        Func<PreparedRow, string> selector,
        string code,
        string message)
    {
        if (rows.Select(selector).Distinct(StringComparer.OrdinalIgnoreCase).Skip(1).Any())
        {
            AddIssueOnce(plan, CflImportIssueSeverity.Warning, code, signalId, message);
        }
    }

    private static string PhaseKey(CflPhase? phase) => phase.HasValue
        ? $"{phase.Value.Number}:{phase.Value.IsOverlap}"
        : string.Empty;

    private static void AddIssueOnce(
        CflImportPlan plan,
        CflImportIssueSeverity severity,
        string code,
        string? signalId,
        string message)
    {
        if (plan.Issues.Any(issue =>
                issue.Code == code &&
                string.Equals(issue.SignalId, signalId, StringComparison.OrdinalIgnoreCase)))
        {
            return;
        }

        plan.Issues.Add(new CflImportIssue(severity, code, signalId, message));
    }

    private static string Canonicalize(
        Location location,
        string jurisdictionName,
        IReadOnlyDictionary<string, DetectorComparisonDefaults>? sourceDetectorDefaults = null)
    {
        var locationValues = string.Join('|',
            location.LocationIdentifier?.Trim().ToUpperInvariant(),
            location.PrimaryName?.Trim(),
            location.SecondaryName?.Trim(),
            location.Latitude.ToString("R", CultureInfo.InvariantCulture),
            location.Longitude.ToString("R", CultureInfo.InvariantCulture),
            location.ChartEnabled,
            location.PedsAre1to1,
            location.LocationTypeId,
            jurisdictionName.Trim().ToUpperInvariant());

        var approaches = location.Approaches
            .Select(approach =>
            {
                var approachValues = string.Join(':',
                    approach.DirectionTypeId,
                    approach.ProtectedPhaseNumber,
                    approach.IsProtectedPhaseOverlap,
                    approach.PermissivePhaseNumber,
                    approach.IsPermissivePhaseOverlap,
                    approach.PedestrianPhaseNumber,
                    approach.IsPedestrianPhaseOverlap,
                    approach.Mph,
                    approach.Description?.Trim());
                var detectors = approach.Detectors
                    .Select(detector =>
                    {
                        var movement = detector.MovementType;
                        var hardware = detector.DetectionHardware;
                        if (sourceDetectorDefaults is not null &&
                            !string.IsNullOrWhiteSpace(detector.DectectorIdentifier) &&
                            sourceDetectorDefaults.TryGetValue(detector.DectectorIdentifier, out var defaults))
                        {
                            if (defaults.IgnoreMovement)
                            {
                                movement = MovementTypes.NA;
                            }

                            if (defaults.IgnoreHardware)
                            {
                                hardware = DetectionHardwareTypes.NA;
                            }
                        }

                        return string.Join(':',
                            detector.DectectorIdentifier?.Trim(),
                            detector.DetectorChannel,
                            detector.DistanceFromStopBar,
                            detector.LaneNumber,
                            movement,
                            detector.LaneType,
                            hardware);
                    })
                    .OrderBy(value => value, StringComparer.Ordinal);
                return $"{approachValues}[{string.Join(',', detectors)}]";
            })
            .OrderBy(value => value, StringComparer.Ordinal);

        return $"{locationValues}::{string.Join(';', approaches)}";
    }

    private readonly record struct ApproachKey(
        DirectionTypes Direction,
        int ProtectedPhaseNumber,
        bool IsProtectedOverlap);

    private readonly record struct DetectorKey(
        int DetectorChannel,
        int? LaneNumber,
        int? DistanceToStopBar,
        MovementTypes Movement);

    private readonly record struct DetectorComparisonDefaults(
        bool IgnoreMovement,
        bool IgnoreHardware);

    private sealed record PreparedRow(
        CflAtspmConfigurationRow Source,
        DirectionTypes Direction,
        CflPhase LanePhase,
        CflPhase DetectorPhase,
        CflPhase? PermissivePhase,
        CflPhase? PedestrianPhase,
        MovementTypes Movement,
        DetectionHardwareTypes Hardware);
}
