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
        Assert.False(parseResult.GetValueForOption(command.DryRunOption));
        Assert.False(parseResult.GetValueForOption(command.StrictOption));
        Assert.Equal(
            new[] { "--url", "--mode", "--effective-date", "--agency", "--dry-run", "--strict" },
            command.Options.Select(option => option.Aliases.First()).ToArray());
    }

    [Fact]
    public void RootCommand_IncludesCflImportCommand()
    {
        var root = new DatabaseInstallerCommands();

        Assert.Contains(root.Children, child => child.Name == "import-cfl-config");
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
            DistanceToStopBar = 0
        };
        var through = CreateRow() with
        {
            LaneNumber = 2,
            LaneType = "Through",
            LanePhase = "2",
            DetectorChannel = 2,
            DetectorPhase = "2",
            DistanceToStopBar = 150
        };

        var plan = new CflConfigurationMapper().Map(new[] { left, through }, EffectiveDate);

        var mapped = Assert.Single(plan.Locations);
        Assert.Equal("Seminole County", mapped.JurisdictionName);
        Assert.Equal("SEM-1005", mapped.Location.LocationIdentifier);
        Assert.Equal("US 17/92 & I-4 WB Ramp", mapped.Location.PrimaryName);
        Assert.Equal(LocationVersionActions.Initial, mapped.Location.VersionAction);
        Assert.Equal(2, mapped.Location.Approaches.Count);

        var leftApproach = Assert.Single(mapped.Location.Approaches, approach => approach.ProtectedPhaseNumber == 5);
        Assert.Equal(DirectionTypes.NW, leftApproach.DirectionTypeId);
        Assert.Equal(2, leftApproach.PermissivePhaseNumber);
        var leftDetector = Assert.Single(leftApproach.Detectors);
        Assert.Equal(MovementTypes.L, leftDetector.MovementType);
        Assert.Equal(LaneTypes.V, leftDetector.LaneType);
        Assert.Equal(DetectionHardwareTypes.InductiveLoops, leftDetector.DetectionHardware);
        Assert.Equal("SEM-1005:NW:5:C7:L1:D0:L", leftDetector.DectectorIdentifier);

        var throughApproach = Assert.Single(mapped.Location.Approaches, approach => approach.ProtectedPhaseNumber == 2);
        var throughDetector = Assert.Single(throughApproach.Detectors);
        Assert.Equal(150, throughDetector.DistanceFromStopBar);
        Assert.Equal(MovementTypes.T, throughDetector.MovementType);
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
    public void Map_QuarantinesDetectorWhenLaneAndDetectorPhasesDisagree()
    {
        var mismatched = CreateRow() with { LanePhase = "2", DetectorPhase = "6" };

        var plan = new CflConfigurationMapper().Map(new[] { mismatched }, EffectiveDate);

        Assert.Empty(plan.Locations);
        Assert.Contains(plan.Issues, issue => issue.Code == "phase-mismatch");
        Assert.Contains(plan.Issues, issue => issue.Code == "no-valid-detectors");
    }

    [Fact]
    public void Map_MapsOverlapAndPedestrianOverlap()
    {
        var row = CreateRow() with
        {
            LanePhase = "O4",
            DetectorPhase = "4",
            LanePhase2 = "O1",
            PedestrianOverlap = 9
        };

        var plan = new CflConfigurationMapper().Map(new[] { row }, EffectiveDate);

        var approach = Assert.Single(Assert.Single(plan.Locations).Location.Approaches);
        Assert.Equal(4, approach.ProtectedPhaseNumber);
        Assert.True(approach.IsProtectedPhaseOverlap);
        Assert.Equal(1, approach.PermissivePhaseNumber);
        Assert.True(approach.IsPermissivePhaseOverlap);
        Assert.Equal(9, approach.PedestrianPhaseNumber);
        Assert.True(approach.IsPedestrianPhaseOverlap);
    }

    [Fact]
    public void AreEquivalent_IgnoresTuningAndManualMappingsUnavailableFromFeed()
    {
        var row = CreateRow() with
        {
            LaneType = "Left Right",
            DetectorType = "Radar"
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
            detectionType => detectionType.Id == DetectionTypes.B);
        var kafkaConfiguration = await context.DeviceConfigurations.SingleAsync();
        Assert.Equal("Kafka", kafkaConfiguration.Description);
        Assert.Equal(TransportProtocols.Unknown, kafkaConfiguration.Protocol);
        var kafkaDevice = await context.Devices.SingleAsync();
        Assert.Equal("KAFKA-SEM-1005", kafkaDevice.DeviceIdentifier);
        Assert.Equal(DeviceTypes.SignalController, kafkaDevice.DeviceType);
        Assert.Equal(DeviceStatus.Active, kafkaDevice.DeviceStatus);
        Assert.True(kafkaDevice.LoggingEnabled);
        Assert.Equal("0.0.0.0", kafkaDevice.Ipaddress);
        Assert.Equal(kafkaConfiguration.Id, kafkaDevice.DeviceConfigurationId);
        Assert.Equal(inserted.Id, kafkaDevice.LocationId);

        context.Devices.Add(new Device
        {
            DeviceIdentifier = "SEM-1005-controller",
            Ipaddress = "0.0.0.0",
            LoggingEnabled = false,
            DeviceStatus = DeviceStatus.Inactive,
            DeviceType = DeviceTypes.SignalController,
            LocationId = inserted.Id
        });
        await context.SaveChangesAsync();

        context.ChangeTracker.Clear();
        var secondResult = await insertService.ImportRowsAsync(new[] { CreateRow() });
        Assert.Equal(0, secondResult.InsertCount);
        Assert.Equal(1, secondResult.UnchangedCount);
        Assert.Equal(1, await context.Locations.CountAsync());
        Assert.Equal(1, await context.DeviceConfigurations.CountAsync());
        Assert.Equal(2, await context.Devices.CountAsync());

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
        Assert.Equal("US 17/92 & Updated Ramp", latest.PrimaryName);
        Assert.Equal(LocationVersionActions.NewVersion, latest.VersionAction);
        Assert.All(await context.Devices.ToListAsync(), device => Assert.Equal(latest.Id, device.LocationId));
        Assert.Equal(1, await context.DeviceConfigurations.CountAsync());
    }

    private static ImportCflConfigHostedService CreateImportService(
        ConfigContext context,
        ImportCflConfigCommandConfiguration configuration) => new(
            NullLogger<ImportCflConfigHostedService>.Instance,
            context,
            new CflConfigurationMapper(),
            Options.Create(configuration));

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
        PedestrianPhase = "P2",
        Manufacturer = "Naztec",
        Model = "Naztec 980ATC",
        Firmware = "76.15G"
    };
}
