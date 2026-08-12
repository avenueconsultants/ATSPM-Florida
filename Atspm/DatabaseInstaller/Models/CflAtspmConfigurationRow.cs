#region license
// Copyright 2026 Utah Departement of Transportation
// for DatabaseInstaller - DatabaseInstaller.Models/CflAtspmConfigurationRow.cs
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

using System.Text.Json.Serialization;

namespace DatabaseInstaller.Models;

/// <summary>
/// A flattened location, approach, and detector row returned by the CFL Smart Roads
/// ATSPM configuration endpoint.
/// </summary>
public sealed record CflAtspmConfigurationRow
{
    [JsonPropertyName("signal_id")]
    public string? SignalId { get; init; }

    [JsonPropertyName("operating_agency")]
    public string? OperatingAgency { get; init; }

    [JsonPropertyName("maintaining_agency")]
    public string? MaintainingAgency { get; init; }

    [JsonPropertyName("longitude")]
    public double? Longitude { get; init; }

    [JsonPropertyName("latitude")]
    public double? Latitude { get; init; }

    [JsonPropertyName("name")]
    public string? Name { get; init; }

    [JsonPropertyName("detector_length")]
    public int? DetectorLength { get; init; }

    [JsonPropertyName("lane_number")]
    public int? LaneNumber { get; init; }

    [JsonPropertyName("lanetype")]
    public string? LaneType { get; init; }

    [JsonPropertyName("lane_phase")]
    public string? LanePhase { get; init; }

    [JsonPropertyName("lane_phase2")]
    public string? LanePhase2 { get; init; }

    [JsonPropertyName("distancetostopbar")]
    public int? DistanceToStopBar { get; init; }

    [JsonPropertyName("approach_direction")]
    public string? ApproachDirection { get; init; }

    [JsonPropertyName("approach_speedlimit")]
    public int? ApproachSpeedLimit { get; init; }

    [JsonPropertyName("approach_nouturn")]
    public bool? ApproachNoUTurn { get; init; }

    [JsonPropertyName("approach_noleft")]
    public bool? ApproachNoLeft { get; init; }

    [JsonPropertyName("approach_nothrough")]
    public bool? ApproachNoThrough { get; init; }

    [JsonPropertyName("approach_noright")]
    public bool? ApproachNoRight { get; init; }

    // The source contract intentionally contains this misspelling.
    [JsonPropertyName("apporach_name")]
    public string? ApproachName { get; init; }

    [JsonPropertyName("approach_preemption")]
    public bool? ApproachPreemption { get; init; }

    [JsonPropertyName("approach_countdownledpedestriansignal")]
    public bool? ApproachCountdownLedPedestrianSignal { get; init; }

    [JsonPropertyName("approach_ledpedestriansignal")]
    public bool? ApproachLedPedestrianSignal { get; init; }

    [JsonPropertyName("approach_countdownpedestriansignal")]
    public bool? ApproachCountdownPedestrianSignal { get; init; }

    [JsonPropertyName("approach_pedestriansignal")]
    public bool? ApproachPedestrianSignal { get; init; }

    [JsonPropertyName("approach_crossingdistance")]
    public int? ApproachCrossingDistance { get; init; }

    [JsonPropertyName("approach_freerightturn")]
    public bool? ApproachFreeRightTurn { get; init; }

    [JsonPropertyName("detector_type")]
    public string? DetectorType { get; init; }

    [JsonPropertyName("detector_channel")]
    public int? DetectorChannel { get; init; }

    [JsonPropertyName("detector_phase")]
    public string? DetectorPhase { get; init; }

    [JsonPropertyName("pedestrian_phase")]
    public string? PedestrianPhase { get; init; }

    [JsonPropertyName("pedestrian_overlap")]
    public int? PedestrianOverlap { get; init; }

    [JsonPropertyName("manufacturer")]
    public string? Manufacturer { get; init; }

    [JsonPropertyName("model")]
    public string? Model { get; init; }

    [JsonPropertyName("firmware")]
    public string? Firmware { get; init; }
}
