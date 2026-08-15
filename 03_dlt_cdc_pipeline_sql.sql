-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 — DLT / Lakeflow Declarative Pipeline (SQL): the same CDC logic
-- MAGIC
-- MAGIC The exam shows CDC in **SQL** at least as often as in Python, and the clause order is itself
-- MAGIC testable. Attach this as pipeline source (it is an alternative to `02`, not a companion —
-- MAGIC running both into the same schema will collide on table names).
-- MAGIC
-- MAGIC Newer runtimes accept `CREATE FLOW ... AS AUTO CDC INTO` as a synonym for `APPLY CHANGES INTO`.
-- MAGIC Both forms are shown.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Bronze — Auto Loader in SQL via read_files()

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze_fleet_cdc
COMMENT "Raw CDC feed for the fleet dimension."
TBLPROPERTIES ("quality" = "bronze", "delta.enableChangeDataFeed" = "true")
AS SELECT
     *,
     _metadata.file_name AS source_file,
     current_timestamp() AS ingest_ts
   FROM STREAM read_files(
     "${source_path}/fleet_master_cdc",
     format => "json",
     inferColumnTypes => true,
     schemaEvolutionMode => "addNewColumns",
     rescuedDataColumn => "_rescued_data"
   );

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze_telemetry
COMMENT "Raw truck telemetry."
TBLPROPERTIES ("quality" = "bronze")
AS SELECT *, _metadata.file_name AS source_file
   FROM STREAM read_files(
     "${source_path}/truck_telemetry",
     format => "json",
     inferColumnTypes => true,
     schemaEvolutionMode => "addNewColumns",
     schemaHints => "truck_id STRING, odometer_km LONG"
   );

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Cleansed view with expectations
-- MAGIC `ON VIOLATION FAIL UPDATE` = `expect_or_fail`; `ON VIOLATION DROP ROW` = `expect_or_drop`;
-- MAGIC no `ON VIOLATION` clause = `expect` (record retained, violation counted).

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE fleet_cdc_clean (
  CONSTRAINT valid_key       EXPECT (truck_id IS NOT NULL)    ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_sequence  EXPECT (updated_at IS NOT NULL)  ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_operation EXPECT (operation IN ('INSERT','UPDATE','DELETE')) ON VIOLATION DROP ROW,
  CONSTRAINT known_depot     EXPECT (home_depot IS NOT NULL)
)
AS SELECT
     truck_id,
     driver_name,
     home_depot,
     status,
     operation,
     CAST(sequence_num AS BIGINT)  AS sequence_num,
     CAST(updated_at AS TIMESTAMP) AS updated_at
   FROM STREAM(live.bronze_fleet_cdc);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## SCD Type 1 — note SEQUENCE BY STRUCT(...)
-- MAGIC The target must be declared as a streaming table **before** the APPLY CHANGES statement.
-- MAGIC Clause order is fixed: KEYS → IGNORE NULL UPDATES → APPLY AS DELETE/TRUNCATE → SEQUENCE BY →
-- MAGIC COLUMNS → STORED AS → TRACK HISTORY ON.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_fleet_current
COMMENT "Current state of the fleet dimension (SCD Type 1).";

APPLY CHANGES INTO live.silver_fleet_current
FROM STREAM(live.fleet_cdc_clean)
KEYS (truck_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY STRUCT(updated_at, sequence_num)   -- tie-break: same updated_at, different sequence_num
COLUMNS * EXCEPT (operation, sequence_num)
STORED AS SCD TYPE 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## SCD Type 2 — history, soft deletes, and TRACK HISTORY ON

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver_fleet_history
COMMENT "SCD Type 2 history for audit / as-of queries.";

APPLY CHANGES INTO live.silver_fleet_history
FROM STREAM(live.fleet_cdc_clean)
KEYS (truck_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY STRUCT(updated_at, sequence_num)
COLUMNS * EXCEPT (operation, sequence_num)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (driver_name);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Equivalent modern syntax (newer runtimes)
-- MAGIC ```sql
-- MAGIC CREATE FLOW fleet_history_flow AS AUTO CDC INTO live.silver_fleet_history
-- MAGIC FROM STREAM(live.fleet_cdc_clean)
-- MAGIC KEYS (truck_id)
-- MAGIC APPLY AS DELETE WHEN operation = 'DELETE'
-- MAGIC SEQUENCE BY STRUCT(updated_at, sequence_num)
-- MAGIC COLUMNS * EXCEPT (operation, sequence_num)
-- MAGIC STORED AS SCD TYPE 2;
-- MAGIC ```
-- MAGIC Also available: **`APPLY CHANGES FROM SNAPSHOT`** — for sources that send a full snapshot per
-- MAGIC period rather than a change log. It infers inserts/updates/deletes by diffing consecutive
-- MAGIC snapshots. If a stem says *"the source sends a complete daily extract, deletes are implied by
-- MAGIC absence"*, that is the answer, not `APPLY CHANGES INTO`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Gold — batch read of the CDC target, never STREAM()

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_depot_summary
COMMENT "Per-depot rollup over current fleet state."
AS SELECT
     home_depot,
     count(DISTINCT truck_id) AS trucks,
     sum(CASE WHEN status = 'ACTIVE' THEN 1 ELSE 0 END) AS active_trucks
   FROM live.silver_fleet_current      -- live.<t>, NOT STREAM(live.<t>)
   GROUP BY home_depot;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## As-of query against the Type 2 table (run after the pipeline completes)
-- MAGIC ```sql
-- MAGIC SELECT truck_id, home_depot, status, __START_AT, __END_AT
-- MAGIC FROM silver_fleet_history
-- MAGIC WHERE truck_id = 'TRK-0003'
-- MAGIC ORDER BY __START_AT;
-- MAGIC
-- MAGIC -- current version only
-- MAGIC SELECT * FROM silver_fleet_history WHERE __END_AT IS NULL;
-- MAGIC ```
