# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — DLT / Lakeflow Declarative Pipeline (Python): CDC on the fleet dimension
# MAGIC
# MAGIC **Do not run this notebook interactively.** Attach it as source to a pipeline:
# MAGIC Workflows → Pipelines → Create → add this notebook → set configuration keys
# MAGIC `source_path` and target catalog/schema → Start.
# MAGIC
# MAGIC Suggested pipeline configuration:
# MAGIC ```
# MAGIC source_path       = /Volumes/main/de_pro_prep/landing
# MAGIC ```
# MAGIC
# MAGIC ### What this demonstrates (maps to Scenarios 2 and 3)
# MAGIC - Auto Loader inside DLT for both the telemetry and the CDC feed
# MAGIC - Expectations: `expect` vs `expect_or_drop` vs `expect_or_fail`
# MAGIC - `apply_changes` **SCD Type 1** with `sequence_by = struct(...)` to break timestamp ties
# MAGIC - `apply_changes` **SCD Type 2** with `apply_as_deletes` and `track_history_except_column_list`
# MAGIC - Streaming table vs materialized view, and why an `apply_changes` target cannot be streamed from

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

SOURCE = spark.conf.get("source_path", "/Volumes/main/de_pro_prep/landing")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Bronze — raw ingest with Auto Loader
# MAGIC Note `schemaEvolutionMode = addNewColumns`: inside DLT the pipeline retries automatically, so
# MAGIC the deliberate failure on a new column is invisible in normal operation. No `mergeSchema` is
# MAGIC needed — DLT manages the target table's schema itself.

# COMMAND ----------

@dlt.table(
    name="bronze_fleet_cdc",
    comment="Raw CDC feed for the fleet dimension. Append-only, no transformations.",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_fleet_cdc():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .load(f"{SOURCE}/fleet_master_cdc")
        .select(
            "*",
            F.col("_metadata.file_name").alias("source_file"),
            F.current_timestamp().alias("ingest_ts"),
        )
    )


@dlt.table(
    name="bronze_telemetry",
    comment="Raw truck telemetry.",
    table_properties={"quality": "bronze"},
)
def bronze_telemetry():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaHints", "truck_id STRING, odometer_km LONG")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .load(f"{SOURCE}/truck_telemetry")
        .withColumn("source_file", F.col("_metadata.file_name"))
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ## Cleansed view with expectations
# MAGIC
# MAGIC | Decorator | Violating record | Pipeline |
# MAGIC |---|---|---|
# MAGIC | `@dlt.expect` | **kept** | continues; violation counted in metrics |
# MAGIC | `@dlt.expect_or_drop` | **dropped** | continues |
# MAGIC | `@dlt.expect_or_fail` | n/a | **pipeline fails immediately** |
# MAGIC
# MAGIC Exam framing: "records must be quarantined, not lost" is *not* `expect_or_drop` — that discards
# MAGIC them. Quarantine = keep them with `expect` and route on the flag, or write a second table with
# MAGIC the inverse predicate.

# COMMAND ----------

@dlt.view(name="fleet_cdc_clean")
@dlt.expect_or_fail("valid_key", "truck_id IS NOT NULL")            # a null key breaks the merge
@dlt.expect_or_fail("valid_sequence", "updated_at IS NOT NULL")     # sequence_by cannot be null
@dlt.expect_or_drop("valid_operation", "operation IN ('INSERT','UPDATE','DELETE')")
@dlt.expect("known_depot", "home_depot IS NOT NULL")                # observed, not enforced
def fleet_cdc_clean():
    return (
        dlt.readStream("bronze_fleet_cdc")
        .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
        .withColumn("sequence_num", F.col("sequence_num").cast("long"))
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver SCD Type 1 — current state only
# MAGIC
# MAGIC **This is Scenario 2.** `sequence_by = F.struct("updated_at", "sequence_num")` is the fix:
# MAGIC struct comparison is lexicographic, so `updated_at` orders and `sequence_num` breaks ties.
# MAGIC With `sequence_by = "updated_at"` alone, `TRK-0001` resolves non-deterministically.

# COMMAND ----------

dlt.create_streaming_table(
    name="silver_fleet_current",
    comment="Current state of the fleet dimension (SCD Type 1).",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver_fleet_current",
    source="fleet_cdc_clean",
    keys=["truck_id"],
    sequence_by=F.struct("updated_at", "sequence_num"),   # <-- tie-breaking composite key
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num", "source_file", "ingest_ts", "_rescued_data"],
    stored_as_scd_type=1,
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver SCD Type 2 — full history
# MAGIC
# MAGIC **This is Scenario 3.** Three things to notice:
# MAGIC - `stored_as_scd_type=2` adds `__START_AT` / `__END_AT` (typed to match the sequence column —
# MAGIC   here a struct, so they are structs).
# MAGIC - `apply_as_deletes` under Type 2 **closes** the row (`__END_AT` set) rather than removing it.
# MAGIC - `track_history_except_column_list=["driver_name"]` means a driver-name change updates the
# MAGIC   current row in place instead of opening a new version.

# COMMAND ----------

dlt.create_streaming_table(
    name="silver_fleet_history",
    comment="Full SCD Type 2 history of the fleet dimension for audit/as-of queries.",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver_fleet_history",
    source="fleet_cdc_clean",
    keys=["truck_id"],
    sequence_by=F.struct("updated_at", "sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num", "source_file", "ingest_ts", "_rescued_data"],
    stored_as_scd_type=2,
    track_history_except_column_list=["driver_name"],   # churn on this column creates no new version
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold — enrichment
# MAGIC
# MAGIC `silver_fleet_current` is an `apply_changes` target, so it is updated **in place** and therefore
# MAGIC **cannot be read with `dlt.readStream`**. Read it with `dlt.read` (batch) and define the result
# MAGIC as a materialized view. Attempting to stream from it is a guaranteed exam distractor.

# COMMAND ----------

@dlt.table(
    name="gold_truck_activity",
    comment="Telemetry enriched with current fleet attributes (stream-static join).",
    table_properties={"quality": "gold"},
)
def gold_truck_activity():
    telemetry = dlt.readStream("bronze_telemetry")          # streaming side
    fleet = dlt.read("silver_fleet_current")                # static side (batch read)
    return (
        telemetry.join(F.broadcast(fleet), "truck_id", "left")
        .select(
            "truck_id", "event_ts", "speed_kph", "fuel_level_pct",
            "home_depot", "status",
        )
    )


@dlt.table(
    name="gold_depot_summary",
    comment="Per-depot rollup. A materialized view: fully recomputed/incrementalised by DLT.",
)
def gold_depot_summary():
    return (
        dlt.read("gold_truck_activity")
        .groupBy("home_depot")
        .agg(
            F.countDistinct("truck_id").alias("trucks"),
            F.avg("speed_kph").alias("avg_speed_kph"),
            F.min("fuel_level_pct").alias("min_fuel_pct"),
        )
    )

# COMMAND ----------
# MAGIC %md
# MAGIC ## Streaming table vs materialized view — the exam distinction
# MAGIC
# MAGIC | | Streaming table | Materialized view |
# MAGIC |---|---|---|
# MAGIC | Defined with | `dlt.readStream(...)` / `STREAM(...)` | `dlt.read(...)` |
# MAGIC | Source must be | append-only | any |
# MAGIC | Processes | each row **once** | recomputes/incrementalises the full result |
# MAGIC | Handles source updates | no (needs `skipChangeCommits`) | yes |
# MAGIC | Right for | ingestion, low-latency transforms | aggregates, joins, dimensional models |
# MAGIC
# MAGIC **Full refresh** clears a streaming table and reprocesses from the source — which fails if the
# MAGIC source files have aged out of the landing zone. Set `pipelines.reset.allowed = false` on tables
# MAGIC whose source data is not retained.
