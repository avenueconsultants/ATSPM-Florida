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
using System.Text.RegularExpressions;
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

public sealed record CflControllerConfiguration(
    string Manufacturer,
    string Model,
    string Firmware);

public sealed class CflMappedLocation
{
    public required Location Location { get; init; }
    public required string JurisdictionName { get; init; }
    public CflControllerConfiguration? ControllerConfiguration { get; init; }
    public bool HasIncompleteConfiguration { get; init; }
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

        var identifiedRows = distinctRows
            .Where(row => !string.IsNullOrWhiteSpace(row.SignalId))
            .Select(row => new
            {
                Row = row,
                OriginalSignalId = row.SignalId!.Trim(),
                CanonicalSignalId = CanonicalizeSignalIdentifier(row.SignalId)
            })
            .ToList();

        var collidingIdentifiers = identifiedRows
            .GroupBy(row => row.CanonicalSignalId, StringComparer.OrdinalIgnoreCase)
            .Where(group => group
                .Select(row => row.OriginalSignalId)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .Skip(1)
                .Any())
            .ToDictionary(
                group => group.Key,
                group => group.Select(row => row.OriginalSignalId).Distinct(StringComparer.OrdinalIgnoreCase).ToList(),
                StringComparer.OrdinalIgnoreCase);

        foreach (var collision in collidingIdentifiers)
        {
            var collisionRowCount = identifiedRows.Count(row =>
                string.Equals(row.CanonicalSignalId, collision.Key, StringComparison.OrdinalIgnoreCase));
            plan.SkippedRowCount += collisionRowCount;
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Error,
                "signal-id-collision",
                collision.Key,
                $"signal_id values {string.Join(", ", collision.Value)} all canonicalize to {collision.Key}; all {collisionRowCount} rows were quarantined."));
        }

        var signalGroups = identifiedRows
            .Where(row => !collidingIdentifiers.ContainsKey(row.CanonicalSignalId))
            .GroupBy(row => row.CanonicalSignalId, row => row.Row, StringComparer.OrdinalIgnoreCase)
            .OrderBy(group => group.Key, StringComparer.OrdinalIgnoreCase);

        foreach (var signalGroup in signalGroups)
        {
            MapSignalGroup(signalGroup.Key, signalGroup.ToList(), effectiveDate, plan);
        }

        return plan;
    }

    /// <summary>
    /// Converts CFL signal identifiers such as SEM-1005 to the seven-character
    /// identifier carried as the Kafka message key.
    /// </summary>
    public static string CanonicalizeSignalIdentifier(string? signalId) =>
        string.IsNullOrWhiteSpace(signalId)
            ? string.Empty
            : signalId.Trim().Replace("-", string.Empty, StringComparison.Ordinal).ToUpperInvariant();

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
        if (signalId.Length != 7)
        {
            plan.SkippedRowCount += rows.Count;
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Error,
                "invalid-signal-id-length",
                signalId,
                $"The canonical signal_id must contain exactly seven characters for Kafka matching; all {rows.Count} rows were skipped."));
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

        var (primaryName, secondaryName) = SplitLocationName(names[0]);
        if (primaryName.Length > 100 || secondaryName.Length > 100)
        {
            plan.SkippedRowCount += rows.Count;
            plan.Issues.Add(new CflImportIssue(
                CflImportIssueSeverity.Error,
                "location-name-too-long",
                signalId,
                $"A primary or secondary location name exceeds the ATSPM 100-character limit; all {rows.Count} rows were quarantined."));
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

        var detectorRows = preparedRows.Where(row => row.HasDetector).ToList();
        if (detectorRows.Count == 0)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "no-valid-detectors",
                signalId,
                "No valid detectors could be mapped. The location and Kafka device will still be imported for event collection.");
        }

        AssignDetectionTypes(signalId, detectorRows, plan);

        var maintainingAgency = MostCommonText(rows.Select(row => row.MaintainingAgency));
        var note = string.IsNullOrWhiteSpace(maintainingAgency)
            ? ImportNotePrefix
            : $"{ImportNotePrefix}; maintaining agency: {maintainingAgency}";
        var controllerConfiguration = MapControllerConfiguration(signalId, rows, plan);

        var pedestrianRelationships = BuildPedestrianRelationships(preparedRows);
        var pedsAre1to1 = pedestrianRelationships.Count > 0 && pedestrianRelationships.All(relationship =>
            !relationship.OverlapNumber.HasValue &&
            relationship.PedestrianPhaseNumber == relationship.ConcurrentVehiclePhaseNumber);

        var location = new Location
        {
            LocationIdentifier = signalId,
            PrimaryName = primaryName,
            SecondaryName = secondaryName,
            Latitude = coordinates[0].Latitude!.Value,
            Longitude = coordinates[0].Longitude!.Value,
            ChartEnabled = true,
            VersionAction = LocationVersionActions.Initial,
            Note = note,
            Start = effectiveDate,
            PedsAre1to1 = pedsAre1to1,
            LocationTypeId = 1,
            CreatedBy = "DatabaseInstaller.import-cfl-config"
        };

        foreach (var approachGroup in preparedRows
                     .GroupBy(row => new ApproachKey(
                         row.Direction,
                         row.ApproachPhase.Number,
                         row.ApproachPhase.IsOverlap,
                         row.Movement))
                     .OrderBy(group => group.Key.Direction)
                     .ThenBy(group => group.Key.ProtectedPhaseNumber)
                     .ThenBy(group => group.Key.IsProtectedOverlap)
                     .ThenBy(group => group.Key.Movement))
        {
            var approach = MapApproach(signalId, approachGroup.Key, approachGroup.ToList(), effectiveDate, plan);
            ApplyPedestrianValueToVehicleApproach(
                signalId,
                approach,
                pedestrianRelationships,
                plan);
            location.Approaches.Add(approach);
        }

        if (!location.PedsAre1to1)
        {
            foreach (var pedestrianApproach in MapPedestrianApproaches(pedestrianRelationships))
            {
                location.Approaches.Add(pedestrianApproach);
            }
        }

        if (location.Approaches.Count == 0)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "no-valid-approaches",
                signalId,
                "No valid approaches could be mapped. The location and Kafka device will still be imported for event collection.");
        }

        plan.Locations.Add(new CflMappedLocation
        {
            Location = location,
            JurisdictionName = agencies.SingleOrDefault() ?? DefaultJurisdictionName,
            ControllerConfiguration = controllerConfiguration,
            HasIncompleteConfiguration = detectorRows.Count != rows.Count
        });
    }

    private static CflControllerConfiguration? MapControllerConfiguration(
        string signalId,
        IEnumerable<CflAtspmConfigurationRow> rows,
        CflImportPlan plan)
    {
        var manufacturers = DistinctText(rows.Select(row => row.Manufacturer));
        var models = DistinctText(rows.Select(row => row.Model));
        var firmwareVersions = DistinctText(rows.Select(row => row.Firmware));
        var populatedFieldCount = manufacturers.Count + models.Count + firmwareVersions.Count;

        if (populatedFieldCount == 0)
        {
            return null;
        }

        if (manufacturers.Count != 1 || models.Count != 1 || firmwareVersions.Count != 1)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "inconsistent-controller-configuration",
                signalId,
                "Controller manufacturer, model, and firmware must each contain one consistent value; the physical controller device was not created.");
            return null;
        }

        if (manufacturers[0].Length > 48 || models[0].Length > 48 || firmwareVersions[0].Length > 24)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "controller-configuration-too-long",
                signalId,
                "Controller manufacturer/model or firmware exceeds the database limit; the physical controller device was not created.");
            return null;
        }

        return new CflControllerConfiguration(manufacturers[0], models[0], firmwareVersions[0]);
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
                "One or more detectors without detector_channel were omitted; usable approach configuration was retained.");
        }

        if (!TryMapDirection(row.ApproachDirection, out var direction))
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "invalid-direction",
                signalId,
                $"Unsupported approach_direction '{row.ApproachDirection}' caused one or more approach/detector rows to be omitted.");
            return false;
        }

        if (!TryParsePhase(row.LanePhase, out var lanePhase))
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "invalid-lane-phase",
                signalId,
                $"Invalid lane_phase '{row.LanePhase}' caused one or more approach/detector rows to be omitted.");
            return false;
        }

        var hasDetectorPhase = TryParsePhase(row.DetectorPhase, out var detectorPhase);
        if (!hasDetectorPhase)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "invalid-detector-phase",
                signalId,
                $"Invalid detector_phase '{row.DetectorPhase}' caused one or more detectors to be omitted; the lane-phase approach was retained.");
        }

        var hasDetector = row.DetectorChannel.HasValue && hasDetectorPhase;
        if (lanePhase.HasUnsupportedRightSuffix || (hasDetector && detectorPhase.HasUnsupportedRightSuffix))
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

        var detectorUsesSecondaryLanePhase = hasDetector && permissivePhase.HasValue &&
                                             lanePhase.Number != detectorPhase.Number &&
                                             permissivePhase.Value.Number == detectorPhase.Number;
        if (hasDetector && lanePhase.Number != detectorPhase.Number)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                detectorUsesSecondaryLanePhase
                    ? "detector-uses-secondary-lane-phase"
                    : "unmatched-detector-phase",
                signalId,
                detectorUsesSecondaryLanePhase
                    ? "A detector_phase matched lane_phase2 instead of lane_phase; the detector was assigned to detector_phase and lane_phase2 was not treated as permissive."
                    : "A detector_phase matched neither lane_phase nor lane_phase2; the detector was assigned to detector_phase and the row requires manual phase review.");
        }

        var approachPhase = hasDetector && lanePhase.Number != detectorPhase.Number
            ? detectorPhase
            : lanePhase;
        if (detectorUsesSecondaryLanePhase ||
            permissivePhase?.Number == approachPhase.Number)
        {
            permissivePhase = null;
        }

        CflPhase? pedestrianPhase = null;
        if (!string.IsNullOrWhiteSpace(row.PedestrianPhase))
        {
            if (TryParsePhase(row.PedestrianPhase, out var parsedPedestrianPhase))
            {
                pedestrianPhase = parsedPedestrianPhase with { IsOverlap = false };
            }
            else
            {
                AddIssueOnce(
                    plan,
                    CflImportIssueSeverity.Warning,
                    "invalid-pedestrian-phase",
                    signalId,
                    $"Invalid pedestrian_phase '{row.PedestrianPhase}' was ignored.");
            }
        }

        CflPhase? pedestrianOverlap = null;
        if (row.PedestrianOverlap.HasValue)
        {
            if (row.PedestrianOverlap.Value > 0)
            {
                pedestrianOverlap = new CflPhase(
                    row.PedestrianOverlap.Value,
                    IsOverlap: true,
                    HasUnsupportedRightSuffix: false);
            }
            else
            {
                AddIssueOnce(
                    plan,
                    CflImportIssueSeverity.Warning,
                    "invalid-pedestrian-overlap",
                    signalId,
                    $"Invalid pedestrian_overlap '{row.PedestrianOverlap}' was ignored.");
            }
        }

        if (pedestrianOverlap.HasValue && !pedestrianPhase.HasValue)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "pedestrian-overlap-without-phase",
                signalId,
                "A pedestrian_overlap without pedestrian_phase could not be assigned and was ignored.");
            pedestrianOverlap = null;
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
            hasDetectorPhase ? detectorPhase : null,
            approachPhase,
            permissivePhase,
            pedestrianPhase,
            pedestrianOverlap,
            movement,
            hardware);
        return true;
    }

    private static void AssignDetectionTypes(
        string signalId,
        IReadOnlyCollection<PreparedRow> rows,
        CflImportPlan plan)
    {
        foreach (var row in rows)
        {
            switch (row.Source.DistanceToStopBar)
            {
                case 0:
                    row.DetectionTypes.Add(DetectionTypes.SBP);
                    break;
                case > 0:
                    row.DetectionTypes.Add(DetectionTypes.AP);
                    break;
                case < 0:
                    row.DetectionTypes.Add(DetectionTypes.B);
                    AddIssueOnce(
                        plan,
                        CflImportIssueSeverity.Warning,
                        "invalid-detector-distance",
                        signalId,
                        "A negative distance to the stop bar could not be classified; Basic detection was assigned.");
                    break;
                case null:
                    row.DetectionTypes.Add(DetectionTypes.B);
                    AddIssueOnce(
                        plan,
                        CflImportIssueSeverity.Warning,
                        "missing-detector-distance",
                        signalId,
                        "A detector without a distance to the stop bar could not be classified; Basic detection was assigned.");
                    break;
            }
        }

        var advanceCandidates = rows
            .Where(row => row.Source.DistanceToStopBar > 0)
            .ToList();

        if (advanceCandidates.Any(row => !row.Source.LaneNumber.HasValue))
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "missing-lane-for-advance-count",
                signalId,
                "A positive-distance detector did not have a lane number, so Advance Count was not assigned to it.");
        }

        foreach (var lane in advanceCandidates
                     .Where(row => row.Source.LaneNumber.HasValue)
                     .GroupBy(row => new AdvanceLaneKey(
                         row.Direction,
                         row.Movement,
                         row.Source.LaneNumber!.Value)))
        {
            var furthestDistance = lane.Max(row => row.Source.DistanceToStopBar!.Value);
            var furthestChannels = lane
                .Where(row => row.Source.DistanceToStopBar == furthestDistance)
                .Select(row => row.Source.DetectorChannel!.Value)
                .Distinct()
                .OrderBy(channel => channel)
                .ToList();

            if (furthestChannels.Count != 1)
            {
                AddIssueOnce(
                    plan,
                    CflImportIssueSeverity.Warning,
                    "ambiguous-advance-count",
                    signalId,
                    "Multiple detectors were tied for the furthest positive distance in a lane, so Advance Count was not assigned for that lane.");
                continue;
            }

            var furthestChannel = furthestChannels[0];
            foreach (var row in lane.Where(row =>
                         row.Source.DistanceToStopBar == furthestDistance &&
                         row.Source.DetectorChannel == furthestChannel))
            {
                row.DetectionTypes.Add(DetectionTypes.AC);
            }
        }
    }

    internal static bool IsImporterManagedDetectionType(DetectionTypes detectionType) =>
        detectionType is DetectionTypes.B or DetectionTypes.AC or DetectionTypes.SBP or DetectionTypes.AP;

    private static Approach MapApproach(
        string signalId,
        ApproachKey key,
        List<PreparedRow> rows,
        DateTime effectiveDate,
        CflImportPlan plan)
    {
        var orderedRows = rows
            .OrderByDescending(row => row.HasDetector)
            .ThenBy(row => row.Source.DetectorChannel)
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
        WarnIfApproachPhaseValuesConflict(
            signalId,
            rows,
            plan,
            row => row.PermissivePhase,
            "permissive-phase-conflict",
            "Approach rows disagree on lane_phase2; a deterministic value was selected.");
        var permissivePhase = SelectApproachPhase(rows.Select(row => row.PermissivePhase));
        var phaseLabel = FormatPhase(key.ProtectedPhaseNumber, key.IsProtectedOverlap);
        var permissiveLabel = permissivePhase.HasValue
            ? $"({FormatPhase(permissivePhase.Value.Number, permissivePhase.Value.IsOverlap)})"
            : string.Empty;

        var approach = new Approach
        {
            Description = $"{key.Direction}{key.Movement} Ph{phaseLabel}{permissiveLabel}",
            Mph = representative.Source.ApproachSpeedLimit,
            ProtectedPhaseNumber = key.ProtectedPhaseNumber,
            IsProtectedPhaseOverlap = key.IsProtectedOverlap,
            PermissivePhaseNumber = permissivePhase?.Number,
            IsPermissivePhaseOverlap = permissivePhase?.IsOverlap ?? false,
            PedestrianPhaseNumber = null,
            IsPedestrianPhaseOverlap = false,
            PedestrianDetectors = null,
            TransitSignalPriorityNumber = null,
            DirectionTypeId = key.Direction,
            CreatedBy = "DatabaseInstaller.import-cfl-config"
        };

        var detectorGroups = orderedRows.Where(row => row.HasDetector).GroupBy(row => new DetectorKey(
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
            var detectorIdentifier = BuildDetectorIdentifier(signalId, detectorGroup.Key.DetectorChannel);
            var detector = new Detector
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
            };
            foreach (var detectionType in detectorRows
                         .SelectMany(row => row.DetectionTypes)
                         .Distinct()
                         .OrderBy(detectionType => detectionType))
            {
                detector.DetectionTypes.Add(new DetectionType { Id = detectionType });
            }

            approach.Detectors.Add(detector);
        }

        return approach;
    }

    private static void ApplyPedestrianValueToVehicleApproach(
        string signalId,
        Approach approach,
        IEnumerable<PedestrianRelationship> relationships,
        CflImportPlan plan)
    {
        var pedestrianValues = relationships
            .Where(relationship =>
                relationship.Direction == approach.DirectionTypeId &&
                relationship.ConcurrentVehiclePhaseNumber == approach.ProtectedPhaseNumber &&
                relationship.IsConcurrentVehiclePhaseOverlap == approach.IsProtectedPhaseOverlap)
            .Select(relationship => new
            {
                Number = relationship.OverlapNumber ?? relationship.PedestrianPhaseNumber,
                IsOverlap = relationship.OverlapNumber.HasValue
            })
            .Distinct()
            .ToList();

        if (pedestrianValues.Count == 1)
        {
            approach.PedestrianPhaseNumber = pedestrianValues[0].Number;
            approach.IsPedestrianPhaseOverlap = pedestrianValues[0].IsOverlap;
            return;
        }

        if (pedestrianValues.Count > 1)
        {
            AddIssueOnce(
                plan,
                CflImportIssueSeverity.Warning,
                "multiple-pedestrian-values-for-vehicle-phase",
                signalId,
                $"Vehicle phase {approach.ProtectedPhaseNumber} has multiple pedestrian phase or overlap values; they were retained on separate detectorless pedestrian approaches and the vehicle approach pedestrian value was left empty.");
        }
    }

    private static List<PedestrianRelationship> BuildPedestrianRelationships(
        IEnumerable<PreparedRow> rows)
    {
        var relationships = new List<PedestrianRelationship>();
        foreach (var group in rows
            .Where(row => row.PedestrianPhase.HasValue)
            .GroupBy(row => new
            {
                row.Direction,
                PedestrianPhaseNumber = row.PedestrianPhase!.Value.Number,
                OverlapNumber = row.PedestrianOverlap?.Number
            }))
        {
            var lanePhases = group
                .Select(row => new
                {
                    row.LanePhase.Number,
                    row.LanePhase.IsOverlap
                })
                .Distinct()
                .ToList();
            var matchingPedestrianPhase = lanePhases
                .Where(phase => phase.Number == group.Key.PedestrianPhaseNumber)
                .ToList();
            var concurrentPhases = matchingPedestrianPhase.Count > 0
                ? matchingPedestrianPhase
                : lanePhases;

            foreach (var concurrentPhase in concurrentPhases)
            {
                var representative = group
                    .Where(row =>
                        row.LanePhase.Number == concurrentPhase.Number &&
                        row.LanePhase.IsOverlap == concurrentPhase.IsOverlap)
                    .OrderBy(row => row.Source.DetectorChannel)
                    .ThenBy(row => row.Source.LaneNumber)
                    .First();

                relationships.Add(new PedestrianRelationship(
                    group.Key.Direction,
                    concurrentPhase.Number,
                    concurrentPhase.IsOverlap,
                    group.Key.PedestrianPhaseNumber,
                    group.Key.OverlapNumber,
                    representative.Source.ApproachSpeedLimit));
            }
        }

        return relationships
            .Distinct()
            .OrderBy(relationship => relationship.Direction)
            .ThenBy(relationship => relationship.ConcurrentVehiclePhaseNumber)
            .ThenBy(relationship => relationship.PedestrianPhaseNumber)
            .ThenBy(relationship => relationship.OverlapNumber)
            .ToList();
    }

    private static IEnumerable<Approach> MapPedestrianApproaches(
        IEnumerable<PedestrianRelationship> relationships)
    {
        return relationships.Select(relationship =>
            {
                var overlapLabel = relationship.OverlapNumber.HasValue
                    ? $"(O{relationship.OverlapNumber.Value})"
                    : string.Empty;

                return new Approach
                {
                    Description = $"{relationship.Direction} PED ONLY Ph{relationship.PedestrianPhaseNumber}{overlapLabel} with Ph{FormatPhase(relationship.ConcurrentVehiclePhaseNumber, relationship.IsConcurrentVehiclePhaseOverlap)}",
                    Mph = relationship.Mph,
                    ProtectedPhaseNumber = relationship.PedestrianPhaseNumber,
                    IsProtectedPhaseOverlap = false,
                    PermissivePhaseNumber = null,
                    IsPermissivePhaseOverlap = false,
                    PedestrianPhaseNumber = relationship.OverlapNumber ?? relationship.PedestrianPhaseNumber,
                    IsPedestrianPhaseOverlap = relationship.OverlapNumber.HasValue,
                    PedestrianDetectors = null,
                    TransitSignalPriorityNumber = null,
                    DirectionTypeId = relationship.Direction,
                    CreatedBy = "DatabaseInstaller.import-cfl-config"
                };
            });
    }

    private static string BuildDetectorIdentifier(string signalId, int detectorChannel) =>
        $"{signalId}{detectorChannel:D3}";

    private static (string PrimaryName, string SecondaryName) SplitLocationName(string name)
    {
        var trimmedName = name.Trim();
        var separator = Regex.Match(
            trimmedName,
            @"\s*[&@]\s*|\s+\bat\b\s+",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
        if (!separator.Success)
        {
            return (trimmedName, string.Empty);
        }

        var primaryName = trimmedName[..separator.Index].Trim();
        var secondaryName = trimmedName[(separator.Index + separator.Length)..].Trim();
        return primaryName.Length > 0 && secondaryName.Length > 0
            ? (primaryName, secondaryName)
            : (trimmedName, string.Empty);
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
        "RADAR" => DetectionHardwareTypes.Radar,
        "MVDS" => DetectionHardwareTypes.MVDS,
        "MAGNOTOMETER" => DetectionHardwareTypes.Magnetometer,
        "MAGNETOMETER" => DetectionHardwareTypes.Magnetometer,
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

    private static string FormatPhase(int number, bool isOverlap) =>
        isOverlap
            ? $"O{number}"
            : number.ToString(CultureInfo.InvariantCulture);

    private static CflPhase? SelectApproachPhase(
        IEnumerable<CflPhase?> phases,
        bool preferOverlap = false)
    {
        var candidates = phases
            .Where(phase => phase.HasValue)
            .Select(phase => phase!.Value)
            .ToList();
        if (preferOverlap && candidates.Any(phase => phase.IsOverlap))
        {
            candidates = candidates.Where(phase => phase.IsOverlap).ToList();
        }

        return candidates
            .GroupBy(phase => new { phase.Number, phase.IsOverlap })
            .OrderByDescending(group => group.Count())
            .ThenBy(group => group.Key.Number)
            .ThenBy(group => group.Key.IsOverlap)
            .Select(group => (CflPhase?)group.First())
            .FirstOrDefault();
    }

    private static void WarnIfApproachPhaseValuesConflict(
        string signalId,
        IEnumerable<PreparedRow> rows,
        CflImportPlan plan,
        Func<PreparedRow, CflPhase?> selector,
        string code,
        string message)
    {
        if (rows
            .Select(selector)
            .Where(phase => phase.HasValue)
            .Select(PhaseKey)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .Skip(1)
            .Any())
        {
            AddIssueOnce(plan, CflImportIssueSeverity.Warning, code, signalId, message);
        }
    }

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
                            hardware,
                            string.Join(',', detector.DetectionTypes
                                .Select(detectionType => detectionType.Id)
                                .Where(IsImporterManagedDetectionType)
                                .Distinct()
                                .OrderBy(detectionType => detectionType)));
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
        bool IsProtectedOverlap,
        MovementTypes Movement);

    private readonly record struct DetectorKey(
        int DetectorChannel,
        int? LaneNumber,
        int? DistanceToStopBar,
        MovementTypes Movement);

    private readonly record struct AdvanceLaneKey(
        DirectionTypes Direction,
        MovementTypes Movement,
        int LaneNumber);

    private readonly record struct PedestrianRelationship(
        DirectionTypes Direction,
        int ConcurrentVehiclePhaseNumber,
        bool IsConcurrentVehiclePhaseOverlap,
        int PedestrianPhaseNumber,
        int? OverlapNumber,
        int? Mph);

    private readonly record struct DetectorComparisonDefaults(
        bool IgnoreMovement,
        bool IgnoreHardware);

    private sealed record PreparedRow(
        CflAtspmConfigurationRow Source,
        DirectionTypes Direction,
        CflPhase LanePhase,
        CflPhase? DetectorPhase,
        CflPhase ApproachPhase,
        CflPhase? PermissivePhase,
        CflPhase? PedestrianPhase,
        CflPhase? PedestrianOverlap,
        MovementTypes Movement,
        DetectionHardwareTypes Hardware)
    {
        public bool HasDetector => Source.DetectorChannel.HasValue && DetectorPhase.HasValue;
        public HashSet<DetectionTypes> DetectionTypes { get; } = new();
    }
}
