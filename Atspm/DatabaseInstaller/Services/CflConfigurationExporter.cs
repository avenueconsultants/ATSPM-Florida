#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Services/CflConfigurationExporter.cs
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

/// <summary>
/// Converts existing ATSPM location graphs back into the flattened row format
/// consumed by <c>import-cfl-config</c>.
/// </summary>
public sealed class CflConfigurationExporter
{
    private const string DefaultJurisdictionName = "Default Jurisdiction";
    private static readonly Regex ConcurrentVehiclePhasePattern = new(
        @"\bwith Ph(?:O)?(?<phase>\d+)\s*$",
        RegexOptions.Compiled | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    public List<CflAtspmConfigurationRow> CreateRows(IEnumerable<Location> locations)
    {
        ArgumentNullException.ThrowIfNull(locations);

        var rows = new List<CflAtspmConfigurationRow>();
        foreach (var location in locations
                     .OrderBy(location => location.LocationIdentifier, StringComparer.OrdinalIgnoreCase)
                     .ThenBy(location => location.Id))
        {
            var agency = string.IsNullOrWhiteSpace(location.Jurisdiction?.Name)
                ? DefaultJurisdictionName
                : location.Jurisdiction.Name.Trim();
            var controller = GetControllerMetadata(location);
            var pedestrianConfigurations = location.Approaches
                .Where(IsPedestrianConfiguration)
                .ToList();

            foreach (var approach in location.Approaches
                         .Where(approach => !IsPedestrianConfiguration(approach))
                         .OrderBy(approach => approach.DirectionTypeId)
                         .ThenBy(approach => approach.ProtectedPhaseNumber)
                         .ThenBy(approach => approach.IsProtectedPhaseOverlap)
                         .ThenBy(approach => approach.Id))
            {
                var pedestrianAssignments = GetPedestrianAssignments(
                    location,
                    approach,
                    pedestrianConfigurations);
                foreach (var detector in approach.Detectors
                             .OrderBy(detector => detector.DetectorChannel)
                             .ThenBy(detector => detector.Id))
                {
                    foreach (var pedestrianAssignment in pedestrianAssignments)
                    {
                        rows.Add(new CflAtspmConfigurationRow
                        {
                            SignalId = location.LocationIdentifier,
                            OperatingAgency = agency,
                            MaintainingAgency = agency,
                            Longitude = location.Longitude,
                            Latitude = location.Latitude,
                            Name = FormatLocationName(location),
                            DetectorLength = null,
                            LaneNumber = detector.LaneNumber,
                            LaneType = FormatMovement(detector.MovementType),
                            LanePhase = FormatPhase(
                                approach.ProtectedPhaseNumber,
                                approach.IsProtectedPhaseOverlap),
                            LanePhase2 = approach.PermissivePhaseNumber.HasValue
                                ? FormatPhase(
                                    approach.PermissivePhaseNumber.Value,
                                    approach.IsPermissivePhaseOverlap)
                                : null,
                            DistanceToStopBar = detector.DistanceFromStopBar,
                            ApproachDirection = FormatDirection(approach.DirectionTypeId),
                            ApproachSpeedLimit = approach.Mph,
                            ApproachName = approach.Description,
                            DetectorType = FormatDetectionHardware(detector.DetectionHardware),
                            DetectorChannel = detector.DetectorChannel,
                            DetectorPhase = FormatPhase(
                                approach.ProtectedPhaseNumber,
                                approach.IsProtectedPhaseOverlap),
                            PedestrianPhase = pedestrianAssignment.PedestrianPhaseNumber.HasValue
                                ? $"P{pedestrianAssignment.PedestrianPhaseNumber.Value.ToString(CultureInfo.InvariantCulture)}"
                                : null,
                            PedestrianOverlap = pedestrianAssignment.OverlapNumber,
                            Manufacturer = controller?.Manufacturer,
                            Model = controller?.Model,
                            Firmware = controller?.Firmware
                        });
                    }
                }
            }
        }

        return rows;
    }

    private static IReadOnlyList<PedestrianAssignment> GetPedestrianAssignments(
        Location location,
        Approach vehicleApproach,
        IReadOnlyCollection<Approach> pedestrianConfigurations)
    {
        var directionConfigurations = pedestrianConfigurations
            .Where(configuration => configuration.DirectionTypeId == vehicleApproach.DirectionTypeId)
            .ToList();
        var matchingConfigurations = directionConfigurations
            .Where(configuration =>
                GetConcurrentVehiclePhase(configuration) == vehicleApproach.ProtectedPhaseNumber)
            .ToList();
        if (matchingConfigurations.Count == 0 &&
            directionConfigurations
                .Select(GetConcurrentVehiclePhase)
                .Where(phase => phase.HasValue)
                .Distinct()
                .Count() == 1)
        {
            matchingConfigurations = directionConfigurations;
        }

        var assignments = matchingConfigurations
            .Select(configuration => new PedestrianAssignment(
                configuration.ProtectedPhaseNumber,
                configuration.IsPedestrianPhaseOverlap
                    ? configuration.PedestrianPhaseNumber
                    : null))
            .Distinct()
            .OrderBy(assignment => assignment.PedestrianPhaseNumber)
            .ThenBy(assignment => assignment.OverlapNumber)
            .ToList();

        if (assignments.Count > 0)
        {
            return assignments;
        }

        if (location.PedsAre1to1)
        {
            return new[]
            {
                new PedestrianAssignment(vehicleApproach.ProtectedPhaseNumber, null)
            };
        }

        if (vehicleApproach.PedestrianPhaseNumber.HasValue)
        {
            return new[]
            {
                vehicleApproach.IsPedestrianPhaseOverlap
                    ? new PedestrianAssignment(null, vehicleApproach.PedestrianPhaseNumber)
                    : new PedestrianAssignment(vehicleApproach.PedestrianPhaseNumber, null)
            };
        }

        return new[] { new PedestrianAssignment(null, null) };
    }

    private static bool IsPedestrianConfiguration(Approach approach) =>
        approach.Detectors.Count == 0 && approach.PedestrianPhaseNumber.HasValue;

    private static int? GetConcurrentVehiclePhase(Approach pedestrianConfiguration)
    {
        var match = ConcurrentVehiclePhasePattern.Match(
            pedestrianConfiguration.Description ?? string.Empty);
        return match.Success &&
               int.TryParse(
                   match.Groups["phase"].Value,
                   NumberStyles.None,
                   CultureInfo.InvariantCulture,
                   out var phase)
            ? phase
            : null;
    }

    private static string FormatLocationName(Location location) =>
        string.IsNullOrWhiteSpace(location.SecondaryName)
            ? location.PrimaryName?.Trim() ?? string.Empty
            : $"{location.PrimaryName?.Trim()} & {location.SecondaryName.Trim()}";

    private static string FormatPhase(int phase, bool isOverlap) =>
        isOverlap
            ? $"O{phase.ToString(CultureInfo.InvariantCulture)}"
            : phase.ToString(CultureInfo.InvariantCulture);

    private static string? FormatDirection(DirectionTypes direction) => direction switch
    {
        DirectionTypes.NB => "Northbound",
        DirectionTypes.SB => "Southbound",
        DirectionTypes.EB => "Eastbound",
        DirectionTypes.WB => "Westbound",
        DirectionTypes.NE => "Northeastbound",
        DirectionTypes.NW => "Northwestbound",
        DirectionTypes.SE => "Southeastbound",
        DirectionTypes.SW => "Southwestbound",
        _ => null
    };

    private static string? FormatMovement(MovementTypes movement) => movement switch
    {
        MovementTypes.L => "Left",
        MovementTypes.R => "Right",
        MovementTypes.T => "Through",
        MovementTypes.TR => "Through Right",
        MovementTypes.TL => "Left Through",
        MovementTypes.LTR => "Left Through Right",
        _ => null
    };

    private static string? FormatDetectionHardware(DetectionHardwareTypes hardware) => hardware switch
    {
        DetectionHardwareTypes.InductiveLoops => "Inductive Loop",
        DetectionHardwareTypes.Video => "Video",
        DetectionHardwareTypes.Radar => "Radar",
        DetectionHardwareTypes.MVDS => "MVDS",
        DetectionHardwareTypes.Magnetometer => "Magnetometer",
        _ => null
    };

    private static ControllerMetadata? GetControllerMetadata(Location location)
    {
        var configuration = location.Devices
            .Where(device => device.DeviceType == DeviceTypes.SignalController)
            .Where(device => device.DeviceConfiguration?.Product is not null)
            .OrderByDescending(device => string.Equals(
                device.DeviceIdentifier,
                location.LocationIdentifier,
                StringComparison.OrdinalIgnoreCase))
            .ThenBy(device => device.DeviceIdentifier, StringComparer.OrdinalIgnoreCase)
            .Select(device => device.DeviceConfiguration)
            .FirstOrDefault(candidate =>
                !string.IsNullOrWhiteSpace(candidate?.Product?.Manufacturer) &&
                !string.IsNullOrWhiteSpace(candidate.Product.Model) &&
                !string.IsNullOrWhiteSpace(candidate.Description));

        return configuration is null
            ? null
            : new ControllerMetadata(
                configuration.Product.Manufacturer.Trim(),
                configuration.Product.Model.Trim(),
                configuration.Description.Trim());
    }

    private sealed record ControllerMetadata(string Manufacturer, string Model, string Firmware);

    private sealed record PedestrianAssignment(
        int? PedestrianPhaseNumber,
        int? OverlapNumber);
}
