using DatabaseInstaller.Commands;
using DatabaseInstaller.Models;
using DatabaseInstaller.Services;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.CommandLine;
using System.Text.Json;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.Data.Enums;
using Utah.Udot.Atspm.Data.Models;
using Xunit;

namespace DatabaseInstallerTests;

public class CflConfigurationMapperTests
{
    private static readonly DateTime EffectiveDate = new(2026, 8, 12, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void Command_ExposesSafeDefaultsAndExpectedOptions()
    {
        var command = new ImportCflConfigCommand();
        var parseResult = command.Parse(Array.Empty<string>());

        Assert.Equal(ImportCflConfigCommand.DefaultUrl, parseResult.GetValueForOption(command.UrlOption));
        Assert.Equal("insert-only", parseResult.GetValueForOption(command.ModeOption));
        Assert.Equal(
            "update",
            command.Parse(new[] { "--mode", "update" }).GetValueForOption(command.ModeOption));
        Assert.False(parseResult.GetValueForOption(command.DryRunOption));
        Assert.False(parseResult.GetValueForOption(command.StrictOption));
        Assert.Equal(
            new[] { "--url", "--file", "--mode", "--effective-date", "--agency", "--dry-run", "--strict" },
            command.Options.Select(option => option.Aliases.First()).ToArray());
    }

    [Fact]
    public void RootCommand_IncludesCflImportCommand()
    {
        var root = new DatabaseInstallerCommands();

        Assert.Contains(root.Children, child => child.Name == "import-cfl-config");
    }

    [Fact]
    public void ExportCommand_ExposesExpectedDefaultsAndIsRegistered()
    {
        var command = new ExportCflConfigCommand();
        var parseResult = command.Parse(Array.Empty<string>());

        Assert.Equal(ExportCflConfigCommand.DefaultOutput, parseResult.GetValueForOption(command.OutputOption));
        Assert.Null(parseResult.GetValueForOption(command.AgencyOption));
        Assert.Equal(
            new[] { "--output", "--agency" },
            command.Options.Select(option => option.Aliases.First()).ToArray());

        var root = new DatabaseInstallerCommands();
        Assert.Contains(root.Children, child => child.Name == "export-cfl-config");
    }

    [Theory]
    [InlineData("5", 5, false, false)]
    [InlineData("O11", 11, true, false)]
    [InlineData("P16", 16, false, false)]
    [InlineData("4R", 4, false, true)]
    public void TryParsePhase_HandlesFeedFormats(
        string value,
        int expectedNumber,
        bool expectedOverlap,
        bool expectedRightSuffix)
    {
        var result = CflConfigurationMapper.TryParsePhase(value, out var phase);

        Assert.True(result);
        Assert.Equal(expectedNumber, phase.Number);
        Assert.Equal(expectedOverlap, phase.IsOverlap);
        Assert.Equal(expectedRightSuffix, phase.HasUnsupportedRightSuffix);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("phase-2")]
    [InlineData("0")]
    public void TryParsePhase_RejectsInvalidValues(string? value)
    {
        Assert.False(CflConfigurationMapper.TryParsePhase(value, out _));
    }

    [Fact]
    public void FeedRow_DeserializesNumericPedestrianOverlap()
    {
        var row = JsonSerializer.Deserialize<CflAtspmConfigurationRow>(
            """{"signal_id":"TEST-1","pedestrian_overlap":9}""");

        Assert.NotNull(row);
        Assert.Equal(9, row.PedestrianOverlap);
    }

    [Fact]
    public void ExportRows_ReconstructsFeedAndRoundTripsStoredConfiguration()
    {
        var location = new Location
        {
            LocationIdentifier = "SEM1005",
            PrimaryName = "US 17/92",
            SecondaryName = "I-4 WB Ramp",
            Longitude = -81.32364,
            Latitude = 28.833835,
            ChartEnabled = true,
            PedsAre1to1 = false,
            LocationTypeId = 1,
            Jurisdiction = new Jurisdiction { Name = "Seminole County" }
        };
        var approach = new Approach
        {
            Description = "NWL Ph5(O2)",
            Mph = 45,
            ProtectedPhaseNumber = 5,
            IsProtectedPhaseOverlap = false,
            PermissivePhaseNumber = 2,
            IsPermissivePhaseOverlap = true,
            PedestrianPhaseNumber = 9,
            IsPedestrianPhaseOverlap = true,
            DirectionTypeId = DirectionTypes.NW
        };
        approach.Detectors.Add(new Detector
        {
            DectectorIdentifier = "SEM1005007",
            DetectorChannel = 7,
            DistanceFromStopBar = 150,
            LaneNumber = 1,
            MovementType = MovementTypes.L,
            LaneType = LaneTypes.V,
            DetectionHardware = DetectionHardwareTypes.InductiveLoops,
            DetectionTypes =
            {
                new DetectionType { Id = DetectionTypes.AC },
                new DetectionType { Id = DetectionTypes.AP }
            }
        });
        location.Approaches.Add(approach);
        location.Approaches.Add(new Approach
        {
            Description = "NW PED ONLY Ph12(O9) with Ph5",
            Mph = 45,
            ProtectedPhaseNumber = 12,
            PedestrianPhaseNumber = 9,
            IsPedestrianPhaseOverlap = true,
            DirectionTypeId = DirectionTypes.NW
        });
        location.Devices.Add(new Device
        {
            DeviceIdentifier = "SEM1005",
            DeviceType = DeviceTypes.SignalController,
            DeviceConfiguration = new DeviceConfiguration
            {
                Description = "76.15G",
                Product = new Product
                {
                    Manufacturer = "Naztec",
                    Model = "Naztec 980ATC"
                }
            }
        });

        var rows = new CflConfigurationExporter().CreateRows(new[] { location });

        var row = Assert.Single(rows);
        Assert.Equal("SEM1005", row.SignalId);
        Assert.Equal("US 17/92 & I-4 WB Ramp", row.Name);
        Assert.Equal("Northwestbound", row.ApproachDirection);
        Assert.Equal("5", row.LanePhase);
        Assert.Equal("O2", row.LanePhase2);
        Assert.Equal("P12", row.PedestrianPhase);
        Assert.Equal(9, row.PedestrianOverlap);
        Assert.Equal("Inductive Loop", row.DetectorType);
        Assert.Equal("Naztec", row.Manufacturer);
        Assert.Equal("Naztec 980ATC", row.Model);
        Assert.Equal("76.15G", row.Firmware);

        var mapped = Assert.Single(new CflConfigurationMapper().Map(rows, EffectiveDate).Locations);
        Assert.True(CflConfigurationMapper.AreEquivalent(mapped, location));
    }

    [Fact]
    public void Map_BuildsLocationApproachDetectorHierarchy()
    {
        var left = CreateRow() with
        {
            LaneNumber = 1,
            LaneType = "Left",
            LanePhase = "5",
            LanePhase2 = "2",
            DetectorChannel = 7,
            DetectorPhase = "5",
            DistanceToStopBar = 0,
            PedestrianPhase = "P2"
        };
        var through = CreateRow() with
        {
            LaneNumber = 2,
            LaneType = "Through",
            LanePhase = "2",
            DetectorChannel = 2,
            DetectorPhase = "2",
            DistanceToStopBar = 150,
            PedestrianPhase = "P2"
        };

        var plan = new CflConfigurationMapper().Map(new[] { left, through }, EffectiveDate);

        var mapped = Assert.Single(plan.Locations);
        Assert.Equal("Seminole County", mapped.JurisdictionName);
        Assert.Equal("SEM1005", mapped.Location.LocationIdentifier);
        Assert.Equal("US 17/92", mapped.Location.PrimaryName);
        Assert.Equal("I-4 WB Ramp", mapped.Location.SecondaryName);
        Assert.Equal(LocationVersionActions.Initial, mapped.Location.VersionAction);
        Assert.Equal(2, mapped.Location.Approaches.Count);

        var leftApproach = Assert.Single(mapped.Location.Approaches, approach => approach.ProtectedPhaseNumber == 5);
        Assert.Equal(DirectionTypes.NW, leftApproach.DirectionTypeId);
        Assert.Equal("NWL Ph5(2)", leftApproach.Description);
        Assert.Equal(2, leftApproach.PermissivePhaseNumber);
        Assert.False(leftApproach.IsPermissivePhaseOverlap);
        Assert.Null(leftApproach.PedestrianPhaseNumber);
        Assert.False(leftApproach.IsPedestrianPhaseOverlap);
        Assert.Null(leftApproach.PedestrianDetectors);
        Assert.True(mapped.Location.PedsAre1to1);
        var leftDetector = Assert.Single(leftApproach.Detectors);
        Assert.Equal(MovementTypes.L, leftDetector.MovementType);
        Assert.Equal(LaneTypes.V, leftDetector.LaneType);
        Assert.Equal(DetectionHardwareTypes.InductiveLoops, leftDetector.DetectionHardware);
        Assert.Equal("SEM1005007", leftDetector.DectectorIdentifier);
        Assert.Equal(
            new[] { DetectionTypes.SBP },
            leftDetector.DetectionTypes.Select(type => type.Id));

        var throughApproach = Assert.Single(mapped.Location.Approaches, approach => approach.ProtectedPhaseNumber == 2);
        Assert.Equal("NWT Ph2", throughApproach.Description);
        var throughDetector = Assert.Single(throughApproach.Detectors);
        Assert.Equal("SEM1005002", throughDetector.DectectorIdentifier);
        Assert.Equal(150, throughDetector.DistanceFromStopBar);
        Assert.Equal(MovementTypes.T, throughDetector.MovementType);
        Assert.Equal(
            new[] { DetectionTypes.AC, DetectionTypes.AP },
            throughDetector.DetectionTypes.Select(type => type.Id));
        Assert.Equal(2, throughApproach.PedestrianPhaseNumber);
        var controllerConfiguration = Assert.IsType<CflControllerConfiguration>(mapped.ControllerConfiguration);
        Assert.Equal("Naztec", controllerConfiguration.Manufacturer);
        Assert.Equal("Naztec 980ATC", controllerConfiguration.Model);
        Assert.Equal("76.15G", controllerConfiguration.Firmware);
    }

    [Theory]
    [InlineData("D5I-5029", null, null, 0)]
    [InlineData("D5I-5023", "4", "4", 1)]
    public void Map_RetainsPartialLocationsAndUsableApproaches(
        string signalId, string? lanePhase, string? detectorPhase, int approachCount)
    {
        var row = CreateRow() with
        {
            SignalId = signalId,
            LanePhase = lanePhase,
            DetectorPhase = detectorPhase,
            DetectorChannel = null
        };

        var plan = new CflConfigurationMapper().Map(new[] { row }, EffectiveDate);

        var mapped = Assert.Single(plan.Locations);
        Assert.Equal(signalId.Replace("-", string.Empty), mapped.Location.LocationIdentifier);
        Assert.True(mapped.HasIncompleteConfiguration);
        Assert.Equal(approachCount, mapped.Location.Approaches.Count);
        Assert.Empty(mapped.Location.Approaches.SelectMany(approach => approach.Detectors));
        if (approachCount > 0)
        {
            var approach = Assert.Single(mapped.Location.Approaches);
            Assert.Equal(4, approach.ProtectedPhaseNumber);
            Assert.Equal(DirectionTypes.NW, approach.DirectionTypeId);
            Assert.Equal(row.ApproachSpeedLimit, approach.Mph);
        }

        Assert.Contains(plan.Issues, issue => issue.Code == "no-valid-detectors");
        Assert.All(plan.Issues, issue => Assert.Equal(CflImportIssueSeverity.Warning, issue.Severity));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("invalid")]
    public void Map_OmitsInvalidDetectorsWhileRetainingLanePhaseApproach(string? detectorPhase)
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateRow() with { DetectorPhase = detectorPhase, LanePhase2 = "2" } },
            EffectiveDate);

        var mapped = Assert.Single(plan.Locations);
        var approach = Assert.Single(mapped.Location.Approaches);
        Assert.Equal(5, approach.ProtectedPhaseNumber);
        Assert.Equal(2, approach.PermissivePhaseNumber);
        Assert.Empty(approach.Detectors);
        Assert.True(mapped.HasIncompleteConfiguration);
        Assert.Contains(plan.Issues, issue => issue.Code == "invalid-detector-phase");
        Assert.All(plan.Issues, issue => Assert.Equal(CflImportIssueSeverity.Warning, issue.Severity));
    }

    [Fact]
    public void Map_PartialRowsDoNotCreateDetectorsOrAffectAdvanceCountSelection()
    {
        var valid = CreateAdvanceRow(1, 2, 100);
        var plan = new CflConfigurationMapper().Map(new[]
        {
            valid,
            valid with { DetectorChannel = null, DistanceToStopBar = 300 },
            valid with { DetectorChannel = 3, DetectorPhase = null, DistanceToStopBar = 500 }
        }, EffectiveDate);

        var mapped = Assert.Single(plan.Locations);
        var detector = Assert.Single(Assert.Single(mapped.Location.Approaches).Detectors);
        Assert.Equal(2, detector.DetectorChannel);
        Assert.Contains(detector.DetectionTypes, type => type.Id == DetectionTypes.AC);
        Assert.True(mapped.HasIncompleteConfiguration);
        Assert.DoesNotContain(plan.Issues, issue => issue.Code == "no-valid-detectors");
    }

    [Fact]
    public void Map_InvalidApproachConfigurationStillRetainsLocation()
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateRow() with { ApproachDirection = "unknown" } }, EffectiveDate);

        var mapped = Assert.Single(plan.Locations);
        Assert.Empty(mapped.Location.Approaches);
        Assert.True(mapped.HasIncompleteConfiguration);
        Assert.Contains(plan.Issues, issue => issue.Code == "no-valid-approaches");
        Assert.All(plan.Issues, issue => Assert.Equal(CflImportIssueSeverity.Warning, issue.Severity));
    }

    [Fact]
    public void Map_AssignsAdvanceCountOnlyToFurthestPositiveDetectorPerLane()
    {
        var rows = new[]
        {
            CreateAdvanceRow(1, 1, 100),
            CreateAdvanceRow(1, 2, 300),
            CreateAdvanceRow(2, 3, 150),
            CreateAdvanceRow(2, 4, 250)
        };

        var plan = new CflConfigurationMapper().Map(rows, EffectiveDate);

        var detectors = Assert.Single(Assert.Single(plan.Locations).Location.Approaches)
            .Detectors
            .ToDictionary(detector => detector.DetectorChannel);
        Assert.Equal(new[] { DetectionTypes.AP }, detectors[1].DetectionTypes.Select(type => type.Id));
        Assert.Equal(new[] { DetectionTypes.AC, DetectionTypes.AP }, detectors[2].DetectionTypes.Select(type => type.Id));
        Assert.Equal(new[] { DetectionTypes.AP }, detectors[3].DetectionTypes.Select(type => type.Id));
        Assert.Equal(new[] { DetectionTypes.AC, DetectionTypes.AP }, detectors[4].DetectionTypes.Select(type => type.Id));
        Assert.DoesNotContain(plan.Issues, issue => issue.Code == "ambiguous-advance-count");
    }

    [Fact]
    public void Map_DoesNotAssignAdvanceCountWhenFurthestDetectorsAreTied()
    {
        var plan = new CflConfigurationMapper().Map(
            new[]
            {
                CreateAdvanceRow(1, 1, 300),
                CreateAdvanceRow(1, 2, 300)
            },
            EffectiveDate);

        var detectors = Assert.Single(Assert.Single(plan.Locations).Location.Approaches).Detectors;
        Assert.All(
            detectors,
            detector => Assert.Equal(
                new[] { DetectionTypes.AP },
                detector.DetectionTypes.Select(type => type.Id)));
        Assert.Contains(plan.Issues, issue => issue.Code == "ambiguous-advance-count");
    }

    [Fact]
    public void Map_DoesNotAssignAdvanceCountWithoutLaneNumber()
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateAdvanceRow(null, 1, 300) },
            EffectiveDate);

        var detector = Assert.Single(Assert.Single(Assert.Single(plan.Locations).Location.Approaches).Detectors);
        Assert.Equal(new[] { DetectionTypes.AP }, detector.DetectionTypes.Select(type => type.Id));
        Assert.Contains(plan.Issues, issue => issue.Code == "missing-lane-for-advance-count");
    }

    [Theory]
    [InlineData("US 17/92 & I-4 WB Ramp", "US 17/92", "I-4 WB Ramp")]
    [InlineData("US 17/92 at I-4 WB Ramp", "US 17/92", "I-4 WB Ramp")]
    [InlineData("US 17/92 AT I-4 WB Ramp", "US 17/92", "I-4 WB Ramp")]
    [InlineData("US 17/92 @ I-4 WB Ramp", "US 17/92", "I-4 WB Ramp")]
    [InlineData("State Road 50", "State Road 50", "")]
    public void Map_SplitsIntersectionName(string name, string expectedPrimary, string expectedSecondary)
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateRow() with { Name = name } },
            EffectiveDate);

        var location = Assert.Single(plan.Locations).Location;
        Assert.Equal(expectedPrimary, location.PrimaryName);
        Assert.Equal(expectedSecondary, location.SecondaryName);
    }

    [Fact]
    public void Map_UsesThreeDigitDetectorChannelInIdentifier()
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateRow() with { DetectorChannel = 123 } },
            EffectiveDate);

        var detector = Assert.Single(Assert.Single(Assert.Single(plan.Locations).Location.Approaches).Detectors);
        Assert.Equal("SEM1005123", detector.DectectorIdentifier);
    }

    [Fact]
    public void Map_UsesPopulatedPermissiveOverlapWhenOtherApproachRowsAreBlank()
    {
        var withoutPermissivePhase = CreateRow() with
        {
            DetectorChannel = 1,
            LanePhase2 = null
        };
        var withPermissiveOverlap = CreateRow() with
        {
            DetectorChannel = 2,
            LaneNumber = 2,
            LanePhase2 = "O1"
        };

        var plan = new CflConfigurationMapper().Map(
            new[] { withoutPermissivePhase, withPermissiveOverlap },
            EffectiveDate);

        var approach = Assert.Single(Assert.Single(plan.Locations).Location.Approaches);
        Assert.Equal(1, approach.PermissivePhaseNumber);
        Assert.True(approach.IsPermissivePhaseOverlap);
        Assert.Equal("NWL Ph5(O1)", approach.Description);
        Assert.DoesNotContain(plan.Issues, issue => issue.Code == "permissive-phase-conflict");
    }

    [Fact]
    public void Map_SplitsMovementsWithDifferentPermissivePhasesIntoSeparateApproaches()
    {
        var left = CreateRow() with
        {
            LanePhase = "4",
            DetectorPhase = "4",
            DetectorChannel = 4,
            LaneType = "Left",
            LanePhase2 = "4"
        };
        var through = CreateRow() with
        {
            LanePhase = "4",
            DetectorPhase = "4",
            DetectorChannel = 6,
            LaneNumber = 2,
            LaneType = "Through",
            LanePhase2 = "O1"
        };

        var plan = new CflConfigurationMapper().Map(new[] { left, through }, EffectiveDate);

        var approaches = Assert.Single(plan.Locations).Location.Approaches;
        Assert.Equal(2, approaches.Count);
        var leftApproach = Assert.Single(approaches, approach => approach.Description == "NWL Ph4");
        Assert.Null(leftApproach.PermissivePhaseNumber);
        Assert.False(leftApproach.IsPermissivePhaseOverlap);
        Assert.Single(leftApproach.Detectors, detector => detector.DetectorChannel == 4);
        var throughApproach = Assert.Single(approaches, approach => approach.Description == "NWT Ph4(O1)");
        Assert.Equal(1, throughApproach.PermissivePhaseNumber);
        Assert.True(throughApproach.IsPermissivePhaseOverlap);
        Assert.Single(throughApproach.Detectors, detector => detector.DetectorChannel == 6);
        Assert.DoesNotContain(plan.Issues, issue => issue.Code == "permissive-phase-conflict");
    }

    [Theory]
    [InlineData(" SEM-1005 ", "SEM1005")]
    [InlineData("BRE0327", "BRE0327")]
    [InlineData("bre-0327", "BRE0327")]
    public void CanonicalizeSignalIdentifier_TrimsAndRemovesHyphens(string source, string expected)
    {
        Assert.Equal(expected, CflConfigurationMapper.CanonicalizeSignalIdentifier(source));
    }

    [Fact]
    public void Map_QuarantinesDistinctSignalIdsThatCollideAfterCanonicalization()
    {
        var first = CreateRow();
        var second = CreateRow() with { SignalId = "SEM1005", DetectorChannel = 8 };

        var plan = new CflConfigurationMapper().Map(new[] { first, second }, EffectiveDate);

        Assert.Empty(plan.Locations);
        Assert.Contains(plan.Issues, issue => issue.Code == "signal-id-collision");
    }

    [Fact]
    public void Map_RejectsCanonicalSignalIdsThatAreNotSevenCharacters()
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateRow() with { SignalId = "AB-12" } },
            EffectiveDate);

        Assert.Empty(plan.Locations);
        Assert.Contains(plan.Issues, issue => issue.Code == "invalid-signal-id-length");
    }

    [Fact]
    public void Map_RemovesExactDuplicateRows()
    {
        var row = CreateRow();

        var plan = new CflConfigurationMapper().Map(new[] { row, row }, EffectiveDate);

        Assert.Equal(2, plan.InputRowCount);
        Assert.Equal(1, plan.DistinctRowCount);
        Assert.Equal(1, plan.SkippedRowCount);
        Assert.Single(plan.Locations);
        Assert.Contains(plan.Issues, issue => issue.Code == "duplicate-rows");
    }

    [Fact]
    public void Map_QuarantinesSignalWithConflictingCoordinates()
    {
        var first = CreateRow();
        var second = CreateRow() with { Latitude = 28.9, DetectorChannel = 8 };

        var plan = new CflConfigurationMapper().Map(new[] { first, second }, EffectiveDate);

        Assert.Empty(plan.Locations);
        Assert.Contains(
            plan.Issues,
            issue => issue.Code == "conflicting-location" &&
                     issue.Severity == CflImportIssueSeverity.Error);
    }

    [Fact]
    public void Map_UsesDetectorPhaseAndFlagsReviewWhenLanePhaseDoesNotMatch()
    {
        var mismatched = CreateRow() with { LanePhase = "2", DetectorPhase = "6" };

        var plan = new CflConfigurationMapper().Map(new[] { mismatched }, EffectiveDate);

        var location = Assert.Single(plan.Locations).Location;
        var approach = Assert.Single(location.Approaches);
        Assert.Equal(6, approach.ProtectedPhaseNumber);
        Assert.Equal(7, Assert.Single(approach.Detectors).DetectorChannel);
        Assert.Contains(plan.Issues, issue => issue.Code == "unmatched-detector-phase");
    }

    [Fact]
    public void Map_MapsOverlapAndPedestrianOverlap()
    {
        var row = CreateRow() with
        {
            LanePhase = "O4",
            DetectorPhase = "4",
            LanePhase2 = "O1",
            PedestrianPhase = "P12",
            PedestrianOverlap = 9
        };

        var plan = new CflConfigurationMapper().Map(new[] { row }, EffectiveDate);

        var location = Assert.Single(plan.Locations).Location;
        var approach = Assert.Single(location.Approaches, approach => approach.Detectors.Count > 0);
        Assert.Equal(4, approach.ProtectedPhaseNumber);
        Assert.True(approach.IsProtectedPhaseOverlap);
        Assert.Equal(1, approach.PermissivePhaseNumber);
        Assert.True(approach.IsPermissivePhaseOverlap);
        Assert.Equal(9, approach.PedestrianPhaseNumber);
        Assert.True(approach.IsPedestrianPhaseOverlap);
        var pedestrian = Assert.Single(location.Approaches, approach => approach.Detectors.Count == 0);
        Assert.Equal(12, pedestrian.ProtectedPhaseNumber);
        Assert.Equal(9, pedestrian.PedestrianPhaseNumber);
        Assert.True(pedestrian.IsPedestrianPhaseOverlap);
    }

    [Fact]
    public void Map_StoresSem2120PedestrianPhaseAndOverlapWithoutMovingVehicleDetectors()
    {
        var row = CreateRow() with
        {
            SignalId = "SEM-2120",
            LaneType = "Through",
            LanePhase = "4",
            DetectorPhase = "4",
            DetectorChannel = 12,
            PedestrianPhase = "P8",
            PedestrianOverlap = 5
        };

        var plan = new CflConfigurationMapper().Map(new[] { row }, EffectiveDate);

        var location = Assert.Single(plan.Locations).Location;
        Assert.False(location.PedsAre1to1);
        var vehicle = Assert.Single(location.Approaches, approach => approach.Detectors.Count > 0);
        Assert.Equal(4, vehicle.ProtectedPhaseNumber);
        Assert.Equal(5, vehicle.PedestrianPhaseNumber);
        Assert.True(vehicle.IsPedestrianPhaseOverlap);
        Assert.Equal(12, Assert.Single(vehicle.Detectors).DetectorChannel);
        var pedestrian = Assert.Single(location.Approaches, approach => approach.Detectors.Count == 0);
        Assert.Equal(8, pedestrian.ProtectedPhaseNumber);
        Assert.Equal(5, pedestrian.PedestrianPhaseNumber);
        Assert.True(pedestrian.IsPedestrianPhaseOverlap);
        Assert.Contains("PED ONLY", pedestrian.Description);
        Assert.Null(pedestrian.PedestrianDetectors);
    }

    [Fact]
    public void Map_NormalizesSem2460PedestrianRelationshipsAndKeepsDetectorsOnVehiclePhases()
    {
        var leftP12 = CreateRow() with
        {
            SignalId = "SEM-2460",
            LaneType = "Left",
            LanePhase = "4",
            DetectorPhase = "4",
            DetectorChannel = 7,
            PedestrianPhase = "P12",
            PedestrianOverlap = 9
        };
        var leftP16 = leftP12 with { PedestrianPhase = "P16", PedestrianOverlap = 5 };
        var rightP12 = leftP12 with
        {
            LaneNumber = 2,
            LaneType = "Right",
            LanePhase = "4R",
            DetectorPhase = "13",
            DetectorChannel = 17
        };
        var rightP16 = rightP12 with { PedestrianPhase = "P16", PedestrianOverlap = 5 };

        var plan = new CflConfigurationMapper().Map(
            new[] { leftP12, leftP16, rightP12, rightP16, rightP12, rightP16 },
            EffectiveDate);

        var location = Assert.Single(plan.Locations).Location;
        Assert.False(location.PedsAre1to1);
        var vehicleApproaches = location.Approaches.Where(approach => approach.Detectors.Count > 0).ToList();
        Assert.Equal(2, vehicleApproaches.Count);
        Assert.Equal(7, Assert.Single(vehicleApproaches, approach => approach.ProtectedPhaseNumber == 4)
            .Detectors.Single().DetectorChannel);
        Assert.Equal(17, Assert.Single(vehicleApproaches, approach => approach.ProtectedPhaseNumber == 13)
            .Detectors.Single().DetectorChannel);
        Assert.All(vehicleApproaches, approach => Assert.Null(approach.PedestrianPhaseNumber));

        var pedestrians = location.Approaches.Where(approach => approach.Detectors.Count == 0).ToList();
        Assert.Equal(2, pedestrians.Count);
        Assert.Contains(
            pedestrians,
            approach => approach.ProtectedPhaseNumber == 12 &&
                        approach.PedestrianPhaseNumber == 9);
        Assert.Contains(
            pedestrians,
            approach => approach.ProtectedPhaseNumber == 16 &&
                        approach.PedestrianPhaseNumber == 5);
        Assert.All(pedestrians, approach => Assert.True(approach.IsPedestrianPhaseOverlap));
        Assert.All(pedestrians, approach => Assert.Contains("PED ONLY", approach.Description));
        Assert.Contains(plan.Issues, issue => issue.Code == "multiple-pedestrian-values-for-vehicle-phase");
        Assert.Contains(plan.Issues, issue => issue.Code == "right-suffix-phase");
        Assert.Contains(plan.Issues, issue => issue.Code == "unmatched-detector-phase");
    }

    [Fact]
    public void Map_UsesDetectorPhaseWhenItMatchesSecondaryLanePhase()
    {
        var row = CreateRow() with
        {
            SignalId = "D5I-4030",
            LaneType = "Through/Right",
            LanePhase = "7",
            LanePhase2 = "4",
            DetectorPhase = "4",
            DetectorChannel = 24
        };

        var plan = new CflConfigurationMapper().Map(new[] { row }, EffectiveDate);

        var approach = Assert.Single(Assert.Single(plan.Locations).Location.Approaches);
        Assert.Equal(4, approach.ProtectedPhaseNumber);
        Assert.Null(approach.PermissivePhaseNumber);
        Assert.Equal(24, Assert.Single(approach.Detectors).DetectorChannel);
        Assert.Contains(plan.Issues, issue => issue.Code == "detector-uses-secondary-lane-phase");
        Assert.DoesNotContain(plan.Issues, issue => issue.Code == "unmatched-detector-phase");
    }

    [Theory]
    [InlineData("Radar", DetectionHardwareTypes.Radar)]
    [InlineData("MVDS", DetectionHardwareTypes.MVDS)]
    [InlineData("Magnotometer", DetectionHardwareTypes.Magnetometer)]
    [InlineData("Magnetometer", DetectionHardwareTypes.Magnetometer)]
    public void Map_RetainsGenericDetectorHardware(
        string sourceHardware,
        DetectionHardwareTypes expectedHardware)
    {
        var plan = new CflConfigurationMapper().Map(
            new[] { CreateRow() with { DetectorType = sourceHardware } },
            EffectiveDate);

        var detector = Assert.Single(Assert.Single(Assert.Single(plan.Locations).Location.Approaches).Detectors);
        Assert.Equal(expectedHardware, detector.DetectionHardware);
        Assert.DoesNotContain(plan.Issues, issue => issue.Code == "unsupported-detector-hardware");
    }

    [Fact]
    public void AreEquivalent_IgnoresTuningAndManualMappingsUnavailableFromFeed()
    {
        var row = CreateRow() with
        {
            LaneType = "Left Right",
            DetectorType = "Unmapped hardware"
        };
        var mapper = new CflConfigurationMapper();
        var source = Assert.Single(mapper.Map(new[] { row }, EffectiveDate).Locations);
        var existing = Assert.Single(mapper.Map(new[] { row }, EffectiveDate).Locations).Location;
        existing.Jurisdiction = new Jurisdiction { Name = source.JurisdictionName };
        var detector = Assert.Single(Assert.Single(existing.Approaches).Detectors);
        detector.MovementType = MovementTypes.LTR;
        detector.DetectionHardware = DetectionHardwareTypes.WavetronixAdvance;
        detector.MinSpeedFilter = 12;
        detector.DecisionPoint = 100;
        detector.MovementDelay = 2;
        detector.LatencyCorrection = 0.5;

        Assert.True(CflConfigurationMapper.AreEquivalent(source, existing));
    }

    [Fact]
    public void AreEquivalent_DetectsMappedDetectorChanges()
    {
        var mapper = new CflConfigurationMapper();
        var source = Assert.Single(mapper.Map(new[] { CreateRow() }, EffectiveDate).Locations);
        var existing = Assert.Single(mapper.Map(new[] { CreateRow() }, EffectiveDate).Locations).Location;
        existing.Jurisdiction = new Jurisdiction { Name = source.JurisdictionName };
        Assert.True(CflConfigurationMapper.AreEquivalent(source, existing));

        Assert.Single(Assert.Single(existing.Approaches).Detectors).DetectorChannel = 99;

        Assert.False(CflConfigurationMapper.AreEquivalent(source, existing));
    }

    [Fact]
    public void AreEquivalent_TracksImporterManagedRolesButIgnoresManualRoles()
    {
        var mapper = new CflConfigurationMapper();
        var source = Assert.Single(mapper.Map(new[] { CreateRow() }, EffectiveDate).Locations);
        var existing = Assert.Single(mapper.Map(new[] { CreateRow() }, EffectiveDate).Locations).Location;
        existing.Jurisdiction = new Jurisdiction { Name = source.JurisdictionName };
        var detector = Assert.Single(Assert.Single(existing.Approaches).Detectors);

        detector.DetectionTypes.Clear();
        detector.DetectionTypes.Add(new DetectionType { Id = DetectionTypes.B });
        Assert.False(CflConfigurationMapper.AreEquivalent(source, existing));

        detector.DetectionTypes.Clear();
        detector.DetectionTypes.Add(new DetectionType { Id = DetectionTypes.SBP });
        detector.DetectionTypes.Add(new DetectionType { Id = DetectionTypes.LLC });
        Assert.True(CflConfigurationMapper.AreEquivalent(source, existing));
    }

    [Fact]
    public async Task ImportRowsAsync_InsertsIdempotentlyAndCreatesChangedVersion()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<ConfigContext>()
            .UseSqlite(connection)
            .Options;
        await using var context = new ConfigContext(options);
        await context.Database.EnsureCreatedAsync();

        var insertService = CreateImportService(
            context,
            new ImportCflConfigCommandConfiguration
            {
                Mode = "insert-only",
                EffectiveDate = EffectiveDate
            });

        var firstResult = await insertService.ImportRowsAsync(new[] { CreateRow() });

        Assert.Equal(1, firstResult.InsertCount);
        var inserted = await context.Locations
            .Include(location => location.Jurisdiction)
            .Include(location => location.Region)
            .Include(location => location.Areas)
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
                    .ThenInclude(detector => detector.DetectionTypes)
            .AsSplitQuery()
            .SingleAsync();
        Assert.Equal("Seminole County", inserted.Jurisdiction.Name);
        Assert.Equal("Default Region", inserted.Region.Description);
        Assert.Equal("Default Area", Assert.Single(inserted.Areas).Name);
        Assert.Contains(
            Assert.Single(Assert.Single(inserted.Approaches).Detectors).DetectionTypes,
            detectionType => detectionType.Id == DetectionTypes.SBP);
        var kafkaConfiguration = await context.DeviceConfigurations
            .SingleAsync(configuration => configuration.Description == "Kafka");
        Assert.Equal("Kafka", kafkaConfiguration.Description);
        Assert.Equal(TransportProtocols.Kafka, kafkaConfiguration.Protocol);
        var controllerConfiguration = await context.DeviceConfigurations
            .Include(configuration => configuration.Product)
            .SingleAsync(configuration => configuration.Description == "76.15G");
        Assert.Equal(TransportProtocols.Unknown, controllerConfiguration.Protocol);
        Assert.Equal("Naztec", controllerConfiguration.Product.Manufacturer);
        Assert.Equal("Naztec 980ATC", controllerConfiguration.Product.Model);
        Assert.Single(await context.Products.ToListAsync());
        var kafkaDevice = await context.Devices
            .SingleAsync(device => device.DeviceIdentifier == "KAFKA-SEM1005");
        Assert.Equal("KAFKA-SEM1005", kafkaDevice.DeviceIdentifier);
        Assert.Equal(DeviceTypes.SignalController, kafkaDevice.DeviceType);
        Assert.Equal(DeviceStatus.Active, kafkaDevice.DeviceStatus);
        Assert.True(kafkaDevice.LoggingEnabled);
        Assert.Equal("0.0.0.0", kafkaDevice.Ipaddress);
        Assert.Equal(kafkaConfiguration.Id, kafkaDevice.DeviceConfigurationId);
        Assert.Equal(inserted.Id, kafkaDevice.LocationId);
        var controllerDevice = await context.Devices
            .SingleAsync(device => device.DeviceIdentifier == "SEM1005");
        Assert.False(controllerDevice.LoggingEnabled);
        Assert.Equal(DeviceTypes.SignalController, controllerDevice.DeviceType);
        Assert.Equal(DeviceStatus.Active, controllerDevice.DeviceStatus);
        Assert.Equal(controllerConfiguration.Id, controllerDevice.DeviceConfigurationId);
        Assert.Equal(inserted.Id, controllerDevice.LocationId);

        context.ChangeTracker.Clear();
        var secondResult = await insertService.ImportRowsAsync(new[] { CreateRow() });
        Assert.Equal(0, secondResult.InsertCount);
        Assert.Equal(1, secondResult.UnchangedCount);
        Assert.Equal(1, await context.Locations.CountAsync());
        Assert.Equal(2, await context.DeviceConfigurations.CountAsync());
        Assert.Equal(1, await context.Products.CountAsync());
        Assert.Equal(2, await context.Devices.CountAsync());

        var deviceToDisable = await context.Devices.SingleAsync(device => device.DeviceIdentifier == "KAFKA-SEM1005");
        deviceToDisable.LoggingEnabled = false;
        deviceToDisable.DeviceStatus = DeviceStatus.Inactive;
        await context.SaveChangesAsync();

        context.ChangeTracker.Clear();
        var versionService = CreateImportService(
            context,
            new ImportCflConfigCommandConfiguration
            {
                Mode = "version",
                EffectiveDate = EffectiveDate.AddDays(1)
            });
        var versionResult = await versionService.ImportRowsAsync(
            new[] { CreateRow() with { Name = "US 17/92 & Updated Ramp" } });

        Assert.Equal(1, versionResult.VersionCount);
        Assert.Equal(2, await context.Locations.CountAsync());
        var latest = await context.Locations.OrderByDescending(location => location.Start).FirstAsync();
        Assert.Equal("US 17/92", latest.PrimaryName);
        Assert.Equal("Updated Ramp", latest.SecondaryName);
        Assert.Equal(LocationVersionActions.NewVersion, latest.VersionAction);
        Assert.All(await context.Devices.ToListAsync(), device => Assert.Equal(latest.Id, device.LocationId));
        Assert.Equal(2, await context.DeviceConfigurations.CountAsync());
        Assert.Equal(1, await context.Products.CountAsync());
        var disabledKafkaDevice = await context.Devices
            .SingleAsync(device => device.DeviceIdentifier == "KAFKA-SEM1005");
        Assert.False(disabledKafkaDevice.LoggingEnabled);
        Assert.Equal(DeviceStatus.Inactive, disabledKafkaDevice.DeviceStatus);
    }

    [Fact]
    public async Task ImportRowsAsync_UpdateModeChangesLatestLocationInPlace()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<ConfigContext>()
            .UseSqlite(connection)
            .Options;
        await using var context = new ConfigContext(options);
        await context.Database.EnsureCreatedAsync();

        var insertService = CreateImportService(
            context,
            new ImportCflConfigCommandConfiguration
            {
                Mode = "insert-only",
                EffectiveDate = EffectiveDate
            });
        var removedOnUpdateRow = CreateRow() with
        {
            LaneNumber = 2,
            LaneType = "Through",
            LanePhase = "2",
            DetectorChannel = 2,
            DetectorPhase = "2",
            ApproachDirection = "Eastbound"
        };
        await insertService.ImportRowsAsync(new[] { CreateRow(), removedOnUpdateRow });

        var original = await context.Locations
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
                    .ThenInclude(detector => detector.DetectionTypes)
            .SingleAsync();
        var originalLocationId = original.Id;
        var originalStart = original.Start;
        var originalVersionAction = original.VersionAction;
        var originalApproach = Assert.Single(
            original.Approaches,
            approach => approach.ProtectedPhaseNumber == 5);
        var originalApproachId = originalApproach.Id;
        var originalDetector = Assert.Single(originalApproach.Detectors);
        var originalDetectorId = originalDetector.Id;
        original.PrimaryName = "US 17/92 & I-4 WB Ramp";
        original.SecondaryName = string.Empty;
        originalApproach.Description = "US 17/92 NW phase 5";
        originalDetector.DectectorIdentifier = "SEM1005:NW:5:C7:L1:D0:L";
        originalDetector.MinSpeedFilter = 12;
        originalDetector.DecisionPoint = 34;
        originalDetector.DetectionTypes.Add(
            await context.DetectionTypes.SingleAsync(type => type.Id == DetectionTypes.LLC));
        originalDetector.DetectionTypes.Add(
            await context.DetectionTypes.SingleAsync(type => type.Id == DetectionTypes.AS));
        await context.SaveChangesAsync();

        context.ChangeTracker.Clear();
        var updateService = CreateImportService(
            context,
            new ImportCflConfigCommandConfiguration
            {
                Mode = "update",
                EffectiveDate = EffectiveDate.AddDays(2)
            });
        var changedRow = CreateRow() with
        {
            Name = "US 17/92 at Updated Ramp",
            ApproachSpeedLimit = 35,
            DistanceToStopBar = 25
        };

        var updateResult = await updateService.ImportRowsAsync(new[] { changedRow });

        Assert.Equal(1, updateResult.UpdateCount);
        Assert.Equal(0, updateResult.VersionCount);
        Assert.Equal(1, await context.Locations.CountAsync());
        var updated = await context.Locations
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
                    .ThenInclude(detector => detector.DetectionTypes)
            .SingleAsync();
        Assert.Equal(originalLocationId, updated.Id);
        Assert.Equal(originalStart, updated.Start);
        Assert.Equal(originalVersionAction, updated.VersionAction);
        Assert.Equal("US 17/92", updated.PrimaryName);
        Assert.Equal("Updated Ramp", updated.SecondaryName);
        var updatedApproach = Assert.Single(updated.Approaches);
        Assert.Equal(originalApproachId, updatedApproach.Id);
        Assert.Equal("NWL Ph5", updatedApproach.Description);
        Assert.Equal(35, updatedApproach.Mph);
        var updatedDetector = Assert.Single(updatedApproach.Detectors);
        Assert.Equal(originalDetectorId, updatedDetector.Id);
        Assert.Equal("SEM1005007", updatedDetector.DectectorIdentifier);
        Assert.Equal(25, updatedDetector.DistanceFromStopBar);
        Assert.Equal(12, updatedDetector.MinSpeedFilter);
        Assert.Equal(34, updatedDetector.DecisionPoint);
        Assert.Equal(
            new[] { DetectionTypes.AC, DetectionTypes.AS, DetectionTypes.LLC, DetectionTypes.AP },
            updatedDetector.DetectionTypes.Select(type => type.Id).OrderBy(type => type));
        Assert.Equal(1, await context.Approaches.CountAsync());
        Assert.Equal(1, await context.Detectors.CountAsync());
        Assert.All(await context.Devices.ToListAsync(), device => Assert.Equal(originalLocationId, device.LocationId));

        context.ChangeTracker.Clear();
        var secondResult = await updateService.ImportRowsAsync(new[] { changedRow });
        Assert.Equal(0, secondResult.UpdateCount);
        Assert.Equal(1, secondResult.UnchangedCount);
        Assert.Equal(1, await context.Locations.CountAsync());
    }

    [Fact]
    public async Task ImportRowsAsync_UpdateModePreservesVehicleAndPedestrianConfigurationIds()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<ConfigContext>()
            .UseSqlite(connection)
            .Options;
        await using var context = new ConfigContext(options);
        await context.Database.EnsureCreatedAsync();

        var sourceRow = CreateRow() with
        {
            SignalId = "SEM-2120",
            LaneType = "Through",
            LanePhase = "4",
            DetectorPhase = "4",
            DetectorChannel = 12,
            PedestrianPhase = "P8",
            PedestrianOverlap = 5
        };
        var insertService = CreateImportService(
            context,
            new ImportCflConfigCommandConfiguration
            {
                Mode = "insert-only",
                EffectiveDate = EffectiveDate
            });

        var insertResult = await insertService.ImportRowsAsync(new[] { sourceRow });
        Assert.Equal(1, insertResult.InsertCount);
        var inserted = await context.Locations
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
            .SingleAsync();
        var vehicle = Assert.Single(inserted.Approaches, approach => approach.Detectors.Count > 0);
        var pedestrian = Assert.Single(inserted.Approaches, approach => approach.Detectors.Count == 0);
        var vehicleApproachId = vehicle.Id;
        var detectorId = Assert.Single(vehicle.Detectors).Id;
        var pedestrianApproachId = pedestrian.Id;

        context.ChangeTracker.Clear();
        var updateService = CreateImportService(
            context,
            new ImportCflConfigCommandConfiguration
            {
                Mode = "update",
                EffectiveDate = EffectiveDate.AddDays(1)
            });
        var updateResult = await updateService.ImportRowsAsync(
            new[] { sourceRow with { Name = "US 17/92 at Updated Ramp" } });

        Assert.Equal(1, updateResult.UpdateCount);
        var updated = await context.Locations
            .Include(location => location.Approaches)
                .ThenInclude(approach => approach.Detectors)
            .SingleAsync();
        vehicle = Assert.Single(updated.Approaches, approach => approach.Detectors.Count > 0);
        pedestrian = Assert.Single(updated.Approaches, approach => approach.Detectors.Count == 0);
        Assert.Equal(vehicleApproachId, vehicle.Id);
        Assert.Equal(detectorId, Assert.Single(vehicle.Detectors).Id);
        Assert.Equal(pedestrianApproachId, pedestrian.Id);
        Assert.Equal(8, pedestrian.ProtectedPhaseNumber);
        Assert.Equal(5, pedestrian.PedestrianPhaseNumber);
    }

    [Theory]
    [InlineData("D5I-5029", false)]
    [InlineData("D5I-5023", true)]
    public async Task ImportRowsAsync_PartialLocationCreatesKafkaDeviceIdempotently(
        string signalId, bool hasApproach)
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var context = new ConfigContext(
            new DbContextOptionsBuilder<ConfigContext>().UseSqlite(connection).Options);
        await context.Database.EnsureCreatedAsync();
        var row = CreateRow() with
        {
            SignalId = signalId,
            LanePhase = hasApproach ? "4" : null,
            DetectorPhase = hasApproach ? "4" : null,
            DetectorChannel = null
        };
        var configuration = new ImportCflConfigCommandConfiguration
        {
            EffectiveDate = EffectiveDate,
            Strict = true,
            DryRun = true
        };
        var preview = await CreateImportService(context, configuration).ImportRowsAsync(new[] { row });
        Assert.Equal(1, preview.InsertCount);
        Assert.Empty(await context.Locations.ToListAsync());
        Assert.Empty(await context.Devices.ToListAsync());

        configuration.DryRun = false;
        var service = CreateImportService(context, configuration);
        var result = await service.ImportRowsAsync(new[] { row });
        Assert.Equal(1, result.InsertCount);
        var location = await context.Locations.Include(item => item.Approaches).SingleAsync();
        Assert.Equal(hasApproach ? 1 : 0, location.Approaches.Count);
        Assert.Empty(await context.Detectors.ToListAsync());
        var device = await context.Devices.Include(item => item.DeviceConfiguration)
            .SingleAsync(item => item.DeviceIdentifier == "KAFKA-" + signalId.Replace("-", string.Empty));
        Assert.Equal(location.Id, device.LocationId);
        Assert.Equal(TransportProtocols.Kafka, device.DeviceConfiguration.Protocol);
        Assert.Equal(DeviceStatus.Active, device.DeviceStatus);
        Assert.True(device.LoggingEnabled);
        var deviceId = device.Id;

        context.ChangeTracker.Clear();
        var repeated = await service.ImportRowsAsync(new[] { row });
        Assert.Equal(0, repeated.InsertCount);
        Assert.Equal(1, repeated.UnchangedCount);
        Assert.Single(await context.Locations.ToListAsync());
        Assert.Single(await context.Devices.Where(item => item.Id == deviceId).ToListAsync());
        Assert.Equal(2, await context.Devices.CountAsync());
    }

    [Theory]
    [InlineData("update")]
    [InlineData("version")]
    public async Task ImportRowsAsync_PartialFeedPreservesExistingConfigurationAndRepairsMissingKafkaDevice(
        string mode)
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var context = new ConfigContext(
            new DbContextOptionsBuilder<ConfigContext>().UseSqlite(connection).Options);
        await context.Database.EnsureCreatedAsync();
        await CreateImportService(context, new ImportCflConfigCommandConfiguration
        {
            EffectiveDate = EffectiveDate
        }).ImportRowsAsync(new[] { CreateRow(), CreateAdvanceRow(2, 2, 150) });
        var location = await context.Locations.Include(item => item.Approaches)
            .ThenInclude(approach => approach.Detectors).SingleAsync();
        var locationId = location.Id;
        var approachIds = location.Approaches.Select(approach => approach.Id).OrderBy(id => id).ToArray();
        var detectorIds = location.Approaches.SelectMany(approach => approach.Detectors)
            .Select(detector => detector.Id).OrderBy(id => id).ToArray();
        foreach (var approach in location.Approaches)
        {
            approach.Description = "Manually repaired approach";
        }
        context.Devices.Remove(await context.Devices.SingleAsync(device => device.DeviceIdentifier == "KAFKA-SEM1005"));
        await context.SaveChangesAsync();
        context.ChangeTracker.Clear();

        var result = await CreateImportService(context, new ImportCflConfigCommandConfiguration
        {
            Mode = mode,
            EffectiveDate = EffectiveDate.AddDays(1),
            Strict = true
        }).ImportRowsAsync(new[] { CreateRow() with { DetectorChannel = null, Name = "Changed source name" } });

        Assert.Equal(0, result.UpdateCount);
        Assert.Equal(0, result.VersionCount);
        Assert.Equal(1, result.UnchangedCount);
        location = await context.Locations.Include(item => item.Approaches)
            .ThenInclude(approach => approach.Detectors).SingleAsync();
        Assert.Equal(locationId, location.Id);
        Assert.Equal("US 17/92", location.PrimaryName);
        Assert.Equal(approachIds, location.Approaches.Select(approach => approach.Id).OrderBy(id => id));
        Assert.Equal(detectorIds, location.Approaches.SelectMany(approach => approach.Detectors)
            .Select(detector => detector.Id).OrderBy(id => id));
        Assert.All(location.Approaches, approach => Assert.Equal("Manually repaired approach", approach.Description));
        var device = await context.Devices.SingleAsync(item => item.DeviceIdentifier == "KAFKA-SEM1005");
        Assert.Equal(locationId, device.LocationId);
        Assert.True(device.LoggingEnabled);
        Assert.Equal(DeviceStatus.Active, device.DeviceStatus);
    }

    [Theory]
    [InlineData("update")]
    [InlineData("version")]
    public async Task ImportRowsAsync_CompleteFeedUpgradesPartialLocationWithoutDuplicatingDevices(string mode)
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        await using var context = new ConfigContext(
            new DbContextOptionsBuilder<ConfigContext>().UseSqlite(connection).Options);
        await context.Database.EnsureCreatedAsync();
        var complete = CreateRow() with { PedestrianPhase = "P5" };
        await CreateImportService(context, new ImportCflConfigCommandConfiguration
        {
            EffectiveDate = EffectiveDate
        }).ImportRowsAsync(new[] { complete with { DetectorChannel = null } });
        var originalApproachId = (await context.Approaches.SingleAsync()).Id;
        var deviceIds = await context.Devices.Select(device => device.Id).OrderBy(id => id).ToArrayAsync();
        context.ChangeTracker.Clear();

        var service = CreateImportService(context, new ImportCflConfigCommandConfiguration
        {
            Mode = mode,
            EffectiveDate = EffectiveDate.AddDays(1)
        });
        var result = await service.ImportRowsAsync(new[] { complete });
        Assert.Equal(mode == "update" ? 1 : 0, result.UpdateCount);
        Assert.Equal(mode == "version" ? 1 : 0, result.VersionCount);
        var latest = await context.Locations.Include(item => item.Approaches)
            .ThenInclude(approach => approach.Detectors).OrderByDescending(item => item.Start).FirstAsync();
        var approach = Assert.Single(latest.Approaches);
        Assert.Equal(5, approach.PedestrianPhaseNumber);
        Assert.Single(approach.Detectors);
        if (mode == "update")
        {
            Assert.Equal(originalApproachId, approach.Id);
        }
        Assert.Equal(deviceIds, await context.Devices.Select(device => device.Id).OrderBy(id => id).ToArrayAsync());
        Assert.All(await context.Devices.ToListAsync(), device => Assert.Equal(latest.Id, device.LocationId));

        context.ChangeTracker.Clear();
        var repeated = await service.ImportRowsAsync(new[] { complete });
        Assert.Equal(0, repeated.UpdateCount);
        Assert.Equal(0, repeated.VersionCount);
        Assert.Equal(1, repeated.UnchangedCount);
    }

    private static ImportCflConfigHostedService CreateImportService(
        ConfigContext context,
        ImportCflConfigCommandConfiguration configuration) => new(
            NullLogger<ImportCflConfigHostedService>.Instance,
            context,
            new CflConfigurationMapper(),
            Options.Create(configuration));

    private static CflAtspmConfigurationRow CreateAdvanceRow(
        int? laneNumber,
        int detectorChannel,
        int distanceToStopBar) => CreateRow() with
        {
            ApproachDirection = "Northbound",
            LaneNumber = laneNumber,
            LaneType = "Through",
            LanePhase = "2",
            LanePhase2 = null,
            DetectorChannel = detectorChannel,
            DetectorPhase = "2",
            DistanceToStopBar = distanceToStopBar
        };

    private static CflAtspmConfigurationRow CreateRow() => new()
    {
        SignalId = "SEM-1005",
        OperatingAgency = "Seminole County",
        MaintainingAgency = "Seminole County",
        Longitude = -81.32364,
        Latitude = 28.833835,
        Name = "US 17/92 & I-4 WB Ramp",
        DetectorLength = 40,
        LaneNumber = 1,
        LaneType = "Left",
        LanePhase = "5",
        DistanceToStopBar = 0,
        ApproachDirection = "NorthWestbound",
        ApproachSpeedLimit = 45,
        ApproachName = "US 17/92",
        DetectorType = "Inductive Loop",
        DetectorChannel = 7,
        DetectorPhase = "5",
        PedestrianPhase = null,
        Manufacturer = "Naztec",
        Model = "Naztec 980ATC",
        Firmware = "76.15G"
    };
}
