#region license
// Copyright 2026 Utah Departement of Transportation
// Licensed under the Apache License, Version 2.0 (the "License");
#endregion

using Microsoft.EntityFrameworkCore.Migrations;
using Npgsql.EntityFrameworkCore.PostgreSQL.Metadata;

#nullable disable

namespace Utah.Udot.ATSPM.PostgreSQLDatabaseProvider.Migrations.EventLog;

public partial class AddKafkaEventStaging : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.CreateTable(
            name: "KafkaCompressedHourState",
            columns: table => new
            {
                LocationIdentifier = table.Column<string>(type: "character varying(10)", maxLength: 10, nullable: false),
                DeviceId = table.Column<int>(type: "integer", nullable: false),
                EventHourStart = table.Column<DateTime>(type: "timestamp", nullable: false),
                LastCompactedUtc = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false),
                FinalizedUtc = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                TimingPlansProcessedUtc = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: true),
                TimingPlansDirty = table.Column<bool>(type: "boolean", nullable: false)
            },
            constraints: table => table.PrimaryKey(
                "PK_KafkaCompressedHourState",
                x => new { x.LocationIdentifier, x.DeviceId, x.EventHourStart }),
            comment: "Kafka compressed-hour processing state");

        migrationBuilder.CreateTable(
            name: "KafkaIngestionBatch",
            columns: table => new
            {
                Id = table.Column<Guid>(type: "uuid", nullable: false),
                Generation = table.Column<long>(type: "bigint", nullable: false),
                ConsumerGroup = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                Topic = table.Column<string>(type: "character varying(249)", maxLength: 249, nullable: false),
                Partition = table.Column<int>(type: "integer", nullable: false),
                StartOffset = table.Column<long>(type: "bigint", nullable: false),
                EndOffset = table.Column<long>(type: "bigint", nullable: false),
                MessageCount = table.Column<int>(type: "integer", nullable: false),
                AcceptedCount = table.Column<int>(type: "integer", nullable: false),
                RejectedCount = table.Column<int>(type: "integer", nullable: false),
                CreatedUtc = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
            },
            constraints: table => table.PrimaryKey("PK_KafkaIngestionBatch", x => x.Id),
            comment: "Kafka partition batch audit metadata");

        migrationBuilder.CreateTable(
            name: "KafkaIngestionCheckpoint",
            columns: table => new
            {
                ConsumerGroup = table.Column<string>(type: "character varying(255)", maxLength: 255, nullable: false),
                Topic = table.Column<string>(type: "character varying(249)", maxLength: 249, nullable: false),
                Partition = table.Column<int>(type: "integer", nullable: false),
                NextOffset = table.Column<long>(type: "bigint", nullable: false),
                TopicId = table.Column<string>(type: "character varying(64)", maxLength: 64, nullable: true),
                Generation = table.Column<long>(type: "bigint", nullable: false),
                UpdatedUtc = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
            },
            constraints: table => table.PrimaryKey(
                "PK_KafkaIngestionCheckpoint",
                x => new { x.ConsumerGroup, x.Topic, x.Partition }),
            comment: "Authoritative Kafka partition checkpoints");

        migrationBuilder.CreateTable(
            name: "KafkaEventSegment",
            columns: table => new
            {
                Id = table.Column<long>(type: "bigint", nullable: false)
                    .Annotation("Npgsql:ValueGenerationStrategy", NpgsqlValueGenerationStrategy.IdentityByDefaultColumn),
                BatchId = table.Column<Guid>(type: "uuid", nullable: false),
                LocationIdentifier = table.Column<string>(type: "character varying(10)", maxLength: 10, nullable: false),
                DeviceId = table.Column<int>(type: "integer", nullable: false),
                EventHourStart = table.Column<DateTime>(type: "timestamp", nullable: false),
                Data = table.Column<byte[]>(type: "bytea", nullable: false),
                EventCount = table.Column<int>(type: "integer", nullable: false),
                FirstEventTimestampLocal = table.Column<DateTime>(type: "timestamp", nullable: false),
                LastEventTimestampLocal = table.Column<DateTime>(type: "timestamp", nullable: false),
                ContainsTimingPlanEvents = table.Column<bool>(type: "boolean", nullable: false),
                CreatedUtc = table.Column<DateTimeOffset>(type: "timestamp with time zone", nullable: false)
            },
            constraints: table =>
            {
                table.PrimaryKey("PK_KafkaEventSegment", x => x.Id);
                table.ForeignKey(
                    name: "FK_KafkaEventSegment_KafkaIngestionBatch_BatchId",
                    column: x => x.BatchId,
                    principalTable: "KafkaIngestionBatch",
                    principalColumn: "Id",
                    onDelete: ReferentialAction.Cascade);
            },
            comment: "Temporary compressed Kafka event segments");

        migrationBuilder.CreateIndex(
            name: "IX_KafkaHourState_Finalization",
            table: "KafkaCompressedHourState",
            columns: new[] { "FinalizedUtc", "EventHourStart" });
        migrationBuilder.CreateIndex(
            name: "IX_KafkaHourState_Timing",
            table: "KafkaCompressedHourState",
            columns: new[] { "TimingPlansDirty", "EventHourStart" });
        migrationBuilder.CreateIndex(
            name: "IX_KafkaIngestionBatch_CreatedUtc",
            table: "KafkaIngestionBatch",
            column: "CreatedUtc");
        migrationBuilder.CreateIndex(
            name: "IX_KafkaIngestionBatch_Offset",
            table: "KafkaIngestionBatch",
            columns: new[] { "ConsumerGroup", "Topic", "Partition", "Generation", "StartOffset" },
            unique: true);
        migrationBuilder.CreateIndex(
            name: "IX_KafkaEventSegment_BatchId",
            table: "KafkaEventSegment",
            column: "BatchId");
        migrationBuilder.CreateIndex(
            name: "IX_KafkaEventSegment_CreatedUtc",
            table: "KafkaEventSegment",
            column: "CreatedUtc");
        migrationBuilder.CreateIndex(
            name: "IX_KafkaSegment_Compaction",
            table: "KafkaEventSegment",
            columns: new[] { "LocationIdentifier", "DeviceId", "EventHourStart", "Id" });
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.DropTable(name: "KafkaCompressedHourState");
        migrationBuilder.DropTable(name: "KafkaEventSegment");
        migrationBuilder.DropTable(name: "KafkaIngestionCheckpoint");
        migrationBuilder.DropTable(name: "KafkaIngestionBatch");
    }
}
