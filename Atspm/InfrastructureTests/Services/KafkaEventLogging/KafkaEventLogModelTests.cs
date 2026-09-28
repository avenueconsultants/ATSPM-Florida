using System;
using System.Linq;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Metadata;
using Utah.Udot.Atspm.Data;
using Utah.Udot.Atspm.PostgreSQLDatabaseProvider;
using Xunit;

namespace Utah.Udot.ATSPM.InfrastructureTests.Services.KafkaEventLogging;

public class KafkaEventLogModelTests
{
    [Fact]
    public void PostgreSqlKafkaMigration_CreatesCompleteSchemaAndCanRollBack()
    {
        var options = new DbContextOptionsBuilder<EventLogContext>()
            .UseNpgsql("Host=localhost;Database=unused;Username=unused;Password=unused",
                provider => provider.MigrationsAssembly(PostgreSqlProvider.Migration)).Options;
        using var context = new EventLogContext(options);
        var migrations = context.Database.GetMigrations().ToArray();
        Assert.Equal(new[] { "20260815120000_AddKafkaEventStaging" },
            migrations.Where(migration => migration.Contains("Kafka")));
        var script = context.GetService<IMigrator>().GenerateScript(
            "20251120154713_5_1_4", "20260815120000_AddKafkaEventStaging");
        Assert.Contains("CREATE TABLE \"KafkaIngestionCheckpoint\"", script);
        Assert.Contains("\"TopicId\" character varying(64)", script);
        Assert.Contains("\"Generation\" bigint NOT NULL", script);
        Assert.Contains("(\"ConsumerGroup\", \"Topic\", \"Partition\", \"Generation\", \"StartOffset\")", script);
        Assert.DoesNotContain("ALTER TABLE", script);

        var rollback = context.GetService<IMigrator>().GenerateScript(
            "20260815120000_AddKafkaEventStaging", "20251120154713_5_1_4");
        Assert.Contains("DROP TABLE \"KafkaEventSegment\"", rollback);
        Assert.Contains("DROP TABLE \"KafkaIngestionBatch\"", rollback);
        Assert.Contains("DROP TABLE \"KafkaIngestionCheckpoint\"", rollback);
        Assert.Contains("DROP TABLE \"KafkaCompressedHourState\"", rollback);
    }

    [Fact]
    public void PostgreSqlSnapshot_HasNoPendingModelChanges()
    {
        var options = new DbContextOptionsBuilder<EventLogContext>()
            .UseNpgsql(
                "Host=localhost;Database=unused;Username=unused;Password=unused",
                provider => provider.MigrationsAssembly(PostgreSqlProvider.Migration))
            .Options;

        using var context = new EventLogContext(options);

        var migrationsAssembly = context.GetService<IMigrationsAssembly>();
        var initializer = context.GetService<IModelRuntimeInitializer>();
        var snapshot = initializer.Initialize(migrationsAssembly.ModelSnapshot!.Model, designTime: true);
        var current = context.GetService<IDesignTimeModel>().Model;
        var differences = context.GetService<IMigrationsModelDiffer>().GetDifferences(
            snapshot.GetRelationalModel(),
            current.GetRelationalModel());

        Assert.Empty(differences.Select(operation => operation is AlterColumnOperation column
            ? $"{operation.GetType().Name}:{column.Table}.{column.Name}:nullable={column.IsNullable}:oldNullable={column.OldColumn.IsNullable}"
            : operation.GetType().Name));

        var migrationType = migrationsAssembly.Migrations["20260815120000_AddKafkaEventStaging"];
        var migration = migrationsAssembly.CreateMigration(migrationType, context.Database.ProviderName!);
        var target = initializer.Initialize(migration.TargetModel, designTime: true);
        Assert.Empty(context.GetService<IMigrationsModelDiffer>().GetDifferences(
            target.GetRelationalModel(), current.GetRelationalModel()));
    }

    [Fact]
    public void PostgreSqlPendingSegmentGroupQuery_IsTranslatable()
    {
        var options = new DbContextOptionsBuilder<EventLogContext>()
            .UseNpgsql(
                "Host=localhost;Database=unused;Username=unused;Password=unused",
                provider => provider.MigrationsAssembly(PostgreSqlProvider.Migration))
            .Options;

        using var context = new EventLogContext(options);

        var query = context.KafkaEventSegments
            .AsNoTracking()
            .Where(segment =>
                segment.Batch.ConsumerGroup == "atspm-event-log-utility" &&
                segment.Batch.Topic == "sample-events" &&
                segment.Id <= 100)
            .Select(segment => new
            {
                segment.LocationIdentifier,
                segment.DeviceId,
                segment.EventHourStart
            })
            .Distinct()
            .OrderBy(key => key.EventHourStart)
            .ThenBy(key => key.LocationIdentifier)
            .Take(100);

        var sql = query.ToQueryString();

        Assert.Contains("SELECT DISTINCT", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("ORDER BY", sql, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("LIMIT", sql, StringComparison.OrdinalIgnoreCase);
    }
}
