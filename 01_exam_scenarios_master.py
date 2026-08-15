# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Ten Exam-Style Scenarios: Auto Loader · Structured Streaming · DLT · CDC
# MAGIC
# MAGIC **Target certification:** Databricks Certified Data Engineer Professional
# MAGIC **Domain:** FleetOps truck telemetry
# MAGIC
# MAGIC ### How to work through this notebook
# MAGIC Each scenario has four cells:
# MAGIC 1. **Scenario + Question** — read it the way you'd read an exam item. Commit to an answer *before* scrolling.
# MAGIC 2. **Answer & Reasoning** — the correct option and *why each distractor fails*. The distractor analysis is where the exam is won.
# MAGIC 3. **Working code** — the pattern, runnable against the data from notebook `00`.
# MAGIC 4. **Exam trigger phrases** — the wording in a question stem that should make this pattern fire in your head.
# MAGIC
# MAGIC ### Coverage map
# MAGIC | # | Scenario | Primary topic |
# MAGIC |---|---|---|
# MAGIC | 1 | Schema drift in the landing zone | Auto Loader schema evolution + `mergeSchema` |
# MAGIC | 2 | Two changes, one timestamp | `SEQUENCE BY` vs `SEQUENCE BY STRUCT(...)` |
# MAGIC | 3 | "Which depot was it assigned to in March?" | SCD Type 1 vs Type 2, `APPLY AS DELETE WHEN` |
# MAGIC | 4 | Upserting a stream into an existing Delta table | `foreachBatch` + `MERGE` + idempotency |
# MAGIC | 5 | Hourly harsh-braking counts that never arrive | Watermarks + output modes |
# MAGIC | 6 | Downstream stream breaks after a GDPR delete | `ignoreChanges` vs `skipChangeCommits` |
# MAGIC | 7 | Propagating only what changed | Change Data Feed |
# MAGIC | 8 | 4 million files in the landing zone | Directory listing vs file notification |
# MAGIC | 9 | "Streaming" that runs 4× a day | `Trigger.AvailableNow` + checkpoint semantics |
# MAGIC | 10 | State store growing without bound | Dedup, `dropDuplicatesWithinWatermark`, RocksDB |

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "1. Catalog")
dbutils.widgets.text("schema", "de_pro_prep", "2. Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
TELEMETRY_PATH = f"{BASE}/truck_telemetry"
FLEET_CDC_PATH = f"{BASE}/fleet_master_cdc"
CHECKPOINT_BASE = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

from pyspark.sql import functions as F
from pyspark.sql import Window
from delta.tables import DeltaTable

print(f"Using {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 1 — The landing zone grew three columns overnight
# MAGIC
# MAGIC FleetOps ingests truck telemetry as JSON into a Unity Catalog volume with Auto Loader,
# MAGIC writing to the Delta table `bronze_telemetry`. The stream has been stable for six weeks.
# MAGIC
# MAGIC Last night the device firmware was upgraded. New files now contain three extra fields:
# MAGIC `driver_id`, `harsh_braking_events`, and a nested `diagnostics` struct. This morning the
# MAGIC job is in a **FAILED** state with `UnknownFieldException`.
# MAGIC
# MAGIC The data engineering lead's requirements:
# MAGIC - New fields must land in `bronze_telemetry` **automatically**, with no code change per field.
# MAGIC - The pipeline must **not** require a manual `ALTER TABLE` for every firmware release.
# MAGIC - A one-off restart on schema change is acceptable; silent data loss is not.
# MAGIC
# MAGIC ### Question
# MAGIC Which configuration satisfies all three requirements?
# MAGIC
# MAGIC **A.** Set `cloudFiles.schemaEvolutionMode = "rescue"` on the read.
# MAGIC
# MAGIC **B.** Set `cloudFiles.schemaEvolutionMode = "addNewColumns"` on the read and `mergeSchema = "true"` on the write.
# MAGIC
# MAGIC **C.** Set `cloudFiles.schemaEvolutionMode = "addNewColumns"` on the read only; the Delta write inherits it.
# MAGIC
# MAGIC **D.** Set `cloudFiles.inferColumnTypes = "true"` and `overwriteSchema = "true"` on the write.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 1 — **B**
# MAGIC
# MAGIC Schema evolution in Auto Loader is a **two-sided** setting, and that is the whole point of the question.
# MAGIC The read side must be willing to *discover* the new column, and the write side must be willing to
# MAGIC *add* it to the target Delta table. Configure only one side and the pipeline still fails.
# MAGIC
# MAGIC **Read side** — `cloudFiles.schemaEvolutionMode = "addNewColumns"` (the default when you supply
# MAGIC `cloudFiles.schemaLocation` and do **not** supply an explicit schema). On encountering a new column
# MAGIC Auto Loader **fails the stream on purpose**, records the updated schema in the schema location, and
# MAGIC the *next* run starts with the wider schema. Under Jobs/DLT with retries enabled this is self-healing —
# MAGIC one failed micro-batch, then normal operation. Nothing is lost, because the offset is not committed.
# MAGIC
# MAGIC **Write side** — `.option("mergeSchema", "true")`, or globally
# MAGIC `spark.databricks.delta.schema.autoMerge.enabled = true`. Without it the write throws
# MAGIC `AnalysisException: A schema mismatch detected`.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A — `rescue`.** The stream never fails and never widens the schema; the three new fields are
# MAGIC   captured as JSON text inside `_rescued_data`. Requirement 1 ("land in the table automatically")
# MAGIC   is not met — they land in a blob column that every downstream query would have to parse.
# MAGIC   `rescue` is the right answer when the question says *"the stream must never fail"* or
# MAGIC   *"malformed records must be retained for later inspection"*.
# MAGIC - **C** — read-side only. Auto Loader will happily produce the new columns; the Delta write then
# MAGIC   rejects them. Classic half-right distractor.
# MAGIC - **D** — `inferColumnTypes` controls *type* inference (vs everything-as-string), not column
# MAGIC   addition. `overwriteSchema` is worse than useless here: it is incompatible with a streaming
# MAGIC   append and, in a batch context, would drop existing data/columns.
# MAGIC
# MAGIC ### The four evolution modes — memorise this table
# MAGIC | Mode | On a new column | Use when |
# MAGIC |---|---|---|
# MAGIC | `addNewColumns` *(default with schemaLocation)* | Stream **fails**, schema updated, succeeds on restart | You want the column, restarts are fine |
# MAGIC | `rescue` | Stream continues; column goes to `_rescued_data` | Stream must never fail |
# MAGIC | `failOnNewColumns` | Stream fails, schema **not** updated | You want a human to approve every change |
# MAGIC | `none` | New columns silently ignored, no `_rescued_data` | Strictly fixed contract |
# MAGIC
# MAGIC > Note: `_rescued_data` exists in **every** mode except `none` — it also catches *type* mismatches
# MAGIC > (Wave 3: `speed_kph` arriving as `"87.3 kph"` against an inferred `double`) and case-mismatched
# MAGIC > column names. A record with a rescued value is **not** dropped; the rest of the row still lands.

# COMMAND ----------

bronze_ckpt = f"{CHECKPOINT_BASE}/s1_bronze_telemetry"
schema_loc = f"{CHECKPOINT_BASE}/s1_schema"

(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_loc)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")   # READ side
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaHints", "truck_id STRING, odometer_km LONG")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .load(TELEMETRY_PATH)
    .select("*",
            F.col("_metadata.file_name").alias("source_file"),
            F.current_timestamp().alias("ingest_ts"))
  .writeStream
    .option("checkpointLocation", bronze_ckpt)
    .option("mergeSchema", "true")                                # WRITE side
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.{SCHEMA}.bronze_telemetry"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Try it:** run Wave 2 in notebook `00`, re-run the cell above. It fails once with
# MAGIC `UnknownFieldException`. Run it a second time — it succeeds and the new columns are present.
# MAGIC That failure is the *designed* behaviour, not a bug.
# MAGIC
# MAGIC Then run Wave 3 and inspect rescued values:
# MAGIC ```sql
# MAGIC SELECT event_id, speed_kph, _rescued_data
# MAGIC FROM bronze_telemetry WHERE _rescued_data IS NOT NULL LIMIT 20;
# MAGIC ```
# MAGIC
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "new fields must be picked up automatically" → `addNewColumns` **+** `mergeSchema`
# MAGIC - "the stream must never fail" / "capture data that doesn't match" → `rescue` + `_rescued_data`
# MAGIC - "changes must be reviewed before they reach the table" → `failOnNewColumns`
# MAGIC - "avoid inferring the wrong type for one column only" → `cloudFiles.schemaHints`

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 2 — Two changes, one timestamp
# MAGIC
# MAGIC The fleet master dimension is fed by a CDC feed from the operational Postgres database.
# MAGIC Each record carries `updated_at` (a transaction timestamp) and `sequence_num` (a monotonically
# MAGIC increasing log position). Records arrive **out of order** because the extractor is parallelised.
# MAGIC
# MAGIC A DLT pipeline applies the feed with:
# MAGIC ```sql
# MAGIC APPLY CHANGES INTO live.silver_fleet
# MAGIC FROM STREAM(live.bronze_fleet_cdc)
# MAGIC KEYS (truck_id)
# MAGIC APPLY AS DELETE WHEN operation = 'DELETE'
# MAGIC SEQUENCE BY updated_at
# MAGIC STORED AS SCD TYPE 1;
# MAGIC ```
# MAGIC
# MAGIC For `TRK-0001`, the source system committed two changes **inside the same transaction**, so both
# MAGIC rows carry an identical `updated_at`. Their `sequence_num` values differ (30 and 31).
# MAGIC After a full refresh, `TRK-0001` sometimes shows depot `BLR-01` and sometimes `CHN-02`.
# MAGIC The correct final state is `CHN-02`.
# MAGIC
# MAGIC ### Question
# MAGIC What is the cause, and what is the minimal fix?
# MAGIC
# MAGIC **A.** The pipeline is missing a watermark; add `withWatermark` on `updated_at`.
# MAGIC
# MAGIC **B.** `SEQUENCE BY` cannot break ties, so ordering among equal keys is non-deterministic. Change to `SEQUENCE BY STRUCT(updated_at, sequence_num)`.
# MAGIC
# MAGIC **C.** SCD Type 1 discards history; switch to `STORED AS SCD TYPE 2` to get the right current row.
# MAGIC
# MAGIC **D.** The source stream must be sorted: add `ORDER BY updated_at, sequence_num` to the bronze view.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 2 — **B**
# MAGIC
# MAGIC `SEQUENCE BY` defines the ordering key used to decide which change *wins* for a given key.
# MAGIC When two records for the same key have an **identical** sequence value, the framework has no
# MAGIC basis to order them and the outcome depends on task/partition ordering — which is exactly why
# MAGIC the result flips between refreshes. This is the single most common real-world CDC bug and it
# MAGIC shows up on the exam almost verbatim.
# MAGIC
# MAGIC The fix is a **composite sequence key**, expressed as a struct. Struct comparison is
# MAGIC lexicographic — field 1 first, then field 2 as tie-breaker — so
# MAGIC `STRUCT(updated_at, sequence_num)` orders by timestamp and resolves ties by log position.
# MAGIC
# MAGIC ```sql
# MAGIC SEQUENCE BY STRUCT(updated_at, sequence_num)
# MAGIC ```
# MAGIC ```python
# MAGIC sequence_by = F.struct("updated_at", "sequence_num")
# MAGIC ```
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A — watermark.** A watermark bounds *state retention* for late data; it has nothing to do
# MAGIC   with tie-breaking between two records that arrived with the same timestamp. Note also that
# MAGIC   `APPLY CHANGES` handles out-of-order arrival natively — that is not the problem here.
# MAGIC - **C — SCD Type 2.** Type 2 would preserve both versions, but with a tied sequence value you
# MAGIC   still cannot tell which one is `__END_AT NULL`. It changes the shape of the wrong answer,
# MAGIC   not the correctness. Also note the question asks for the *minimal* fix.
# MAGIC - **D — `ORDER BY` on a stream.** Global sort is not supported on a streaming DataFrame in
# MAGIC   append/update mode, and even if it were, it would not survive the shuffle into the CDC apply.
# MAGIC   Sorting the source is never the answer to a CDC ordering question.
# MAGIC
# MAGIC ### The rule to carry into the exam
# MAGIC | Source guarantees | Use |
# MAGIC |---|---|
# MAGIC | One strictly increasing column, unique per key | `SEQUENCE BY <col>` |
# MAGIC | Timestamp with possible ties (same transaction, second-granularity clocks) | `SEQUENCE BY STRUCT(ts, tiebreaker)` |
# MAGIC | Kafka-style feed | `SEQUENCE BY STRUCT(partition_ts, offset)` or `STRUCT(lsn_major, lsn_minor)` |
# MAGIC
# MAGIC A `SEQUENCE BY` column **cannot be NULL** for any record — nulls cause the apply to fail.
# MAGIC Coalesce upstream if the source is unreliable.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prove the tie is real, without DLT
# MAGIC The cell below reproduces `APPLY CHANGES ... SCD TYPE 1` logic manually so students can *see*
# MAGIC the ambiguity. `rank_bad` produces two rows tied at rank 1; `rank_good` produces a single winner.

# COMMAND ----------

cdc_raw = (spark.read.format("json").load(FLEET_CDC_PATH))

w_bad = Window.partitionBy("truck_id").orderBy(F.col("updated_at").desc())
w_good = Window.partitionBy("truck_id").orderBy(
    F.struct(F.col("updated_at"), F.col("sequence_num")).desc()
)

(cdc_raw
    .filter("truck_id = 'TRK-0001'")
    .select("truck_id", "home_depot", "status", "updated_at", "sequence_num",
            F.rank().over(w_bad).alias("rank_bad"),
            F.rank().over(w_good).alias("rank_good"))
    .orderBy("sequence_num")
    .display())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "records share the same timestamp" / "committed in the same transaction" → `SEQUENCE BY STRUCT(...)`
# MAGIC - "results differ between runs" / "non-deterministic" on a CDC target → tie in the sequence key
# MAGIC - "records arrive out of order" *alone* → `APPLY CHANGES` already handles this; no fix needed

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 3 — "Which depot was TRK-0003 assigned to in March?"
# MAGIC
# MAGIC Compliance needs to answer, for any past date, which depot a truck was assigned to and whether
# MAGIC it was active. The current `silver_fleet` table is SCD Type 1 — it only holds current state.
# MAGIC
# MAGIC Additional requirements:
# MAGIC - When the source sends `operation = 'DELETE'`, the row must be **closed out** in history, not
# MAGIC   physically removed — auditors must still see it existed.
# MAGIC - `driver_name` changes constantly and is **not** audit-relevant; a driver-name change must
# MAGIC   **not** create a new history version.
# MAGIC - The operational columns `operation` and `sequence_num` must not appear in the target.
# MAGIC
# MAGIC ### Question
# MAGIC Which DLT definition meets all requirements?
# MAGIC
# MAGIC **A.** `STORED AS SCD TYPE 2` with `APPLY AS DELETE WHEN operation = 'DELETE'` and `COLUMNS * EXCEPT (operation, sequence_num)`, plus `TRACK HISTORY ON * EXCEPT (driver_name)`.
# MAGIC
# MAGIC **B.** `STORED AS SCD TYPE 2` with `APPLY AS TRUNCATE WHEN operation = 'DELETE'`.
# MAGIC
# MAGIC **C.** `STORED AS SCD TYPE 1` plus a separate `MATERIALIZED VIEW` that snapshots the table daily.
# MAGIC
# MAGIC **D.** `STORED AS SCD TYPE 2` and post-process with `DELETE FROM silver_fleet WHERE status = 'RETIRED'`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 3 — **A**
# MAGIC
# MAGIC Three distinct clauses each map to one requirement — the exam loves questions where you must
# MAGIC hold all three at once:
# MAGIC
# MAGIC | Requirement | Clause |
# MAGIC |---|---|
# MAGIC | Point-in-time history | `STORED AS SCD TYPE 2` → adds `__START_AT` / `__END_AT` |
# MAGIC | Deletes close the row instead of removing it | `APPLY AS DELETE WHEN operation = 'DELETE'` → sets `__END_AT`, keeps the row |
# MAGIC | Ignore churn on one column | `TRACK HISTORY ON * EXCEPT (driver_name)` |
# MAGIC | Drop operational metadata | `COLUMNS * EXCEPT (operation, sequence_num)` |
# MAGIC
# MAGIC **`TRACK HISTORY ON`** is the clause most people have never used, and precisely for that reason it
# MAGIC gets tested. It controls *which column changes generate a new version*. Without it, every
# MAGIC driver-name edit closes the current row and opens a new one, bloating history. With it, a change
# MAGIC to an untracked column updates the current row **in place** (Type-1 behaviour on that column).
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **B — `APPLY AS TRUNCATE`.** `TRUNCATE` is a real clause, but it means "the source sent a
# MAGIC   full-table-truncate marker; wipe the target" and it is **only valid with SCD TYPE 1**.
# MAGIC   Using it for row-level deletes destroys the table. Know the difference:
# MAGIC   `APPLY AS DELETE WHEN` = row-level; `APPLY AS TRUNCATE WHEN` = table-level, Type 1 only.
# MAGIC - **C — Type 1 + daily snapshots.** Day-grain snapshots cannot answer a question about a change
# MAGIC   that happened at 14:05 and was reverted at 16:20, and the storage cost is far worse.
# MAGIC   Also: you cannot reliably snapshot a DLT-managed table from outside the pipeline.
# MAGIC - **D — post-hoc `DELETE FROM`.** DLT owns its target tables; external DML against a streaming
# MAGIC   table breaks the pipeline's assumptions, and it deletes exactly the history the auditors need.
# MAGIC
# MAGIC ### SCD Type 1 vs Type 2 — the decision rule
# MAGIC - Type 1 → "current state only", "overwrite", "latest record wins", "dimension used only for
# MAGIC   joins on current attributes".
# MAGIC - Type 2 → "history", "as-of", "point-in-time", "audit", "how did this look on date X".
# MAGIC
# MAGIC Also memorise: **the target of `APPLY CHANGES` must be a streaming table**, and you can only
# MAGIC read it downstream as a **materialized view / batch read** — you cannot `STREAM()` from an
# MAGIC `APPLY CHANGES` target, because it is updated in place.
# MAGIC
# MAGIC ### Querying Type 2 as-of a date
# MAGIC ```sql
# MAGIC SELECT * FROM silver_fleet_history
# MAGIC WHERE '2026-03-15' >= __START_AT
# MAGIC   AND ('2026-03-15' < __END_AT OR __END_AT IS NULL);
# MAGIC ```
# MAGIC `__END_AT IS NULL` identifies the current version.

# COMMAND ----------

# MAGIC %md
# MAGIC The runnable pipeline for this scenario lives in **`02_dlt_cdc_pipeline.py`** (Python) and
# MAGIC **`03_dlt_cdc_pipeline_sql.sql`** (SQL). Attach either as a DLT / Lakeflow Declarative
# MAGIC Pipelines source. Both are annotated with the same reasoning.
# MAGIC
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "as of any point in time" / "auditors" → SCD Type 2
# MAGIC - "deleted rows must remain visible" → `APPLY AS DELETE WHEN` (Type 2 closes, does not remove)
# MAGIC - "a change to column X should not create a new version" → `TRACK HISTORY ON * EXCEPT (X)`
# MAGIC - "source sends a full reload marker" → `APPLY AS TRUNCATE WHEN` (Type 1 only)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 4 — Upserting a stream into an existing Delta table
# MAGIC
# MAGIC The `silver_truck_current` table holds one row per truck with its most recent telemetry reading.
# MAGIC It is **not** a DLT table — it is a plain Delta table maintained by a Structured Streaming job,
# MAGIC because several non-DLT jobs write to it too.
# MAGIC
# MAGIC The engineer's first attempt fails:
# MAGIC ```python
# MAGIC (df.writeStream.format("delta").outputMode("update")
# MAGIC    .option("checkpointLocation", ckpt).toTable("silver_truck_current"))
# MAGIC ```
# MAGIC with `Data source delta does not support Update output mode`.
# MAGIC
# MAGIC Constraints:
# MAGIC - A micro-batch may contain **several readings for the same truck**; only the newest must land.
# MAGIC - The job is retried automatically. A retried batch must **not** double-apply.
# MAGIC
# MAGIC ### Question
# MAGIC Which approach is correct?
# MAGIC
# MAGIC **A.** Switch to `outputMode("complete")` and let Delta reconcile the table each batch.
# MAGIC
# MAGIC **B.** Use `foreachBatch`; inside it, deduplicate to one row per `truck_id` and `MERGE` into the target.
# MAGIC
# MAGIC **C.** Use `foreach` with a custom `ForeachWriter` that issues one `MERGE` per row.
# MAGIC
# MAGIC **D.** Write to a staging table in append mode and schedule a separate hourly `MERGE` job.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 4 — **B**
# MAGIC
# MAGIC The Delta streaming sink supports **append** and **complete** only. Upserts into a streaming sink
# MAGIC are done with `foreachBatch`, which hands you each micro-batch as an ordinary **batch DataFrame** —
# MAGIC meaning the full batch API (`MERGE`, multiple writes, `collect`) becomes available.
# MAGIC
# MAGIC Two details make this an exam question rather than a syntax question:
# MAGIC
# MAGIC **1. Deduplicate before the merge.** `MERGE` raises
# MAGIC *"Cannot perform Merge as multiple source rows matched the same target row"* when the source has
# MAGIC more than one row per key. Reduce to one row per key first — `ROW_NUMBER()` over
# MAGIC `PARTITION BY truck_id ORDER BY event_ts DESC`, filtered to `= 1`.
# MAGIC
# MAGIC **2. Idempotency.** `foreachBatch` is **at-least-once**: the same `batchId` can be re-executed
# MAGIC after a failure. Two ways to be safe:
# MAGIC - Make the operation naturally idempotent — a `MERGE` keyed on `truck_id` with a
# MAGIC   `WHEN MATCHED AND source.event_ts > target.event_ts` guard re-applies harmlessly.
# MAGIC - Or use Delta's idempotent-write options `txnAppId` + `txnVersion` (set `txnVersion = batchId`),
# MAGIC   which cause Delta to **skip** a write it has already committed for that app/version pair.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A — complete mode.** Requires a full aggregation and rewrites the entire result every batch.
# MAGIC   It cannot express an upsert against a table that also receives writes from elsewhere, and it
# MAGIC   does not scale.
# MAGIC - **C — `foreach` / `ForeachWriter`.** Operates **row by row** and is meant for external sinks
# MAGIC   without a Spark connector. One `MERGE` per row would be catastrophically slow and each `MERGE`
# MAGIC   is a separate Delta commit. Know the distinction cold: **`foreachBatch` = per micro-batch
# MAGIC   DataFrame; `foreach` = per record.**
# MAGIC - **D — staging + hourly job.** Works, but adds latency and a second pipeline the question did
# MAGIC   not ask for. On the exam, prefer the option that solves it inside the existing stream.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.silver_truck_current (
  truck_id STRING, event_ts TIMESTAMP, latitude DOUBLE, longitude DOUBLE,
  speed_kph DOUBLE, engine_temp_c DOUBLE, fuel_level_pct DOUBLE, odometer_km LONG,
  updated_at TIMESTAMP
) USING DELTA
""")

TARGET = f"{CATALOG}.{SCHEMA}.silver_truck_current"
APP_ID = "fleetops_current_upsert"


def upsert_to_current(micro_batch_df, batch_id):
    # (1) collapse the micro-batch to ONE row per key -- otherwise MERGE errors
    w = Window.partitionBy("truck_id").orderBy(F.col("event_ts").desc())
    latest = (micro_batch_df
              .withColumn("rn", F.row_number().over(w))
              .filter("rn = 1")
              .drop("rn")
              .withColumn("updated_at", F.current_timestamp()))

    # (2) idempotent MERGE: the event_ts guard makes replay a no-op
    (DeltaTable.forName(micro_batch_df.sparkSession, TARGET).alias("t")
        .merge(latest.alias("s"), "t.truck_id = s.truck_id")
        .whenMatchedUpdateAll(condition="s.event_ts > t.event_ts")
        .whenNotMatchedInsertAll()
        .execute())


telemetry_stream = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/s4_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(TELEMETRY_PATH)
    .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
    .select("truck_id", "event_ts", "latitude", "longitude",
            "speed_kph", "engine_temp_c", "fuel_level_pct", "odometer_km"))

(telemetry_stream.writeStream
    .foreachBatch(upsert_to_current)
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/s4_upsert")
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

display(spark.table(TARGET).orderBy("truck_id").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Variant: idempotency via `txnAppId` / `txnVersion`
# MAGIC When the operation inside `foreachBatch` is an **append** (or you write to *multiple* sinks),
# MAGIC the merge guard isn't available. Use Delta's transactional dedup instead:
# MAGIC
# MAGIC ```python
# MAGIC def write_two_sinks(batch_df, batch_id):
# MAGIC     batch_df.cache()                       # avoid recomputing the batch twice
# MAGIC     (batch_df.write.format("delta").mode("append")
# MAGIC        .option("txnAppId", "fleetops_raw").option("txnVersion", batch_id)
# MAGIC        .saveAsTable("sink_a"))
# MAGIC     (batch_df.write.format("delta").mode("append")
# MAGIC        .option("txnAppId", "fleetops_agg").option("txnVersion", batch_id)
# MAGIC        .saveAsTable("sink_b"))
# MAGIC     batch_df.unpersist()
# MAGIC ```
# MAGIC Delta records the highest committed `txnVersion` per `txnAppId` and silently skips any write at
# MAGIC or below it. **Each sink needs its own `txnAppId`** — sharing one would make the second write
# MAGIC be skipped. `batch_df.cache()` in a multi-write `foreachBatch` is itself a favourite exam detail.
# MAGIC
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "upsert a stream into Delta" / "update mode not supported" → `foreachBatch` + `MERGE`
# MAGIC - "multiple source rows matched the same target row" → deduplicate the batch first
# MAGIC - "write the same micro-batch to two sinks" → `foreachBatch` + `cache()` + distinct `txnAppId`
# MAGIC - "exactly-once despite retries" → idempotent merge, or `txnAppId`/`txnVersion`

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 5 — The hourly harsh-braking report is always empty
# MAGIC
# MAGIC A safety dashboard needs harsh-braking events counted per depot per **1-hour tumbling window**,
# MAGIC appended to a Delta table so it can be joined with driver rosters.
# MAGIC
# MAGIC The engineer writes:
# MAGIC ```python
# MAGIC (events
# MAGIC    .groupBy(F.window("event_ts", "1 hour"), "home_depot")
# MAGIC    .agg(F.sum("harsh_braking_events").alias("events"))
# MAGIC  .writeStream.outputMode("append")
# MAGIC    .option("checkpointLocation", ckpt).toTable("gold_braking_hourly"))
# MAGIC ```
# MAGIC The query fails immediately with
# MAGIC *"Append output mode not supported when there are streaming aggregations on streaming
# MAGIC DataFrames/DataSets without watermark"*.
# MAGIC
# MAGIC They switch to `outputMode("update")`. The query now runs, but the table contains **many rows per
# MAGIC window**, each a partial count, and downstream joins double-count.
# MAGIC
# MAGIC ### Question
# MAGIC What change produces exactly one final row per window per depot?
# MAGIC
# MAGIC **A.** Keep `update` mode and add `.dropDuplicates("window", "home_depot")` after the aggregation.
# MAGIC
# MAGIC **B.** Add `.withWatermark("event_ts", "2 hours")` **before** the `groupBy` and use `append` mode.
# MAGIC
# MAGIC **C.** Add `.withWatermark("event_ts", "2 hours")` **after** the `groupBy` and use `append` mode.
# MAGIC
# MAGIC **D.** Use `complete` mode; it emits the whole result table each trigger, so consumers see final values.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 5 — **B**
# MAGIC
# MAGIC Append mode for a **stateful aggregation** means: emit a row only once it can never change again.
# MAGIC The engine can only know that if you tell it how late data may be — that is the watermark.
# MAGIC With `withWatermark("event_ts", "2 hours")`, a window closes and is emitted once the watermark
# MAGIC (max event time seen − 2 hours) passes the **window's end**. State for that window is then dropped.
# MAGIC
# MAGIC Two consequences worth memorising:
# MAGIC - **Latency = window length + watermark delay.** A 1-hour window with a 2-hour watermark means
# MAGIC   results appear roughly 3 hours after the window starts. If a question complains about
# MAGIC   dashboard lag, shortening the watermark is the lever — at the cost of dropping more late data.
# MAGIC - **Records later than the watermark are silently dropped.** They are not routed anywhere.
# MAGIC   If the question says "late data must not be lost", the answer is `update` mode, or a
# MAGIC   separate late-arrival path — not a longer watermark.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A — `dropDuplicates` after aggregation in update mode.** Update mode re-emits a window's row
# MAGIC   every time its count changes; deduplicating downstream keeps an *arbitrary* partial count, not
# MAGIC   the final one. Also, the correct consumption pattern for update-mode output is a `MERGE` via
# MAGIC   `foreachBatch` keyed on the window, not append + dedup.
# MAGIC - **C — watermark placed after `groupBy`.** `withWatermark` must be applied to the DataFrame
# MAGIC   **before** the stateful operator, on the same column used as the event-time column. Applying it
# MAGIC   afterwards has no effect on the aggregation's state management. This "right option, wrong
# MAGIC   position" pairing is a very common exam construction.
# MAGIC - **D — complete mode.** It retains state for **every window forever** (no state is ever
# MAGIC   evicted, watermark or not) and rewrites the entire result each trigger. It is unusable for an
# MAGIC   unbounded event-time aggregation, and it is incompatible with an append-only downstream reader.
# MAGIC
# MAGIC ### Output mode cheat sheet
# MAGIC | Mode | Stateful agg allowed? | State cleaned? | Delta sink? |
# MAGIC |---|---|---|---|
# MAGIC | `append` | Only **with** a watermark | Yes, at watermark | Yes |
# MAGIC | `update` | Yes | Only with a watermark | **No** (use `foreachBatch`) |
# MAGIC | `complete` | Yes | **Never** | Yes, full overwrite |

# COMMAND ----------

braking = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/s5_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaHints", "harsh_braking_events INT, driver_id STRING")
    .load(TELEMETRY_PATH)
    .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
    .withColumn("harsh_braking_events", F.coalesce(F.col("harsh_braking_events"), F.lit(0))))

hourly = (braking
    .withWatermark("event_ts", "2 hours")            # BEFORE the groupBy
    .groupBy(F.window("event_ts", "1 hour"), "truck_id")
    .agg(F.sum("harsh_braking_events").alias("braking_events"),
         F.max("speed_kph").alias("max_speed_kph"),
         F.count("*").alias("readings"))
    .select(F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "truck_id", "braking_events", "max_speed_kph", "readings"))

(hourly.writeStream
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/s5_hourly")
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.{SCHEMA}.gold_braking_hourly"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "append mode … streaming aggregation … without watermark" → add `withWatermark` before `groupBy`
# MAGIC - "one final row per window" → append + watermark
# MAGIC - "results must appear as soon as possible, corrections acceptable" → update mode + `foreachBatch` MERGE
# MAGIC - "state grows forever" on an aggregation → missing watermark, or complete mode
# MAGIC - "late data must never be dropped" → do **not** rely on a watermarked append

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 6 — A GDPR delete broke every downstream stream
# MAGIC
# MAGIC `silver_truck_current` (Scenario 4) is read as a **streaming source** by three gold jobs.
# MAGIC Yesterday, a driver-erasure request ran:
# MAGIC ```sql
# MAGIC DELETE FROM silver_truck_current WHERE driver_id = 'DRV-142';
# MAGIC UPDATE silver_truck_current SET home_depot = 'DEL-05' WHERE truck_id = 'TRK-0007';
# MAGIC ```
# MAGIC All three gold jobs failed with:
# MAGIC *"Detected a data update … This is currently not supported."*
# MAGIC
# MAGIC Two different gold jobs have different needs:
# MAGIC - **Job A** builds a rolling audit log and must **never reprocess** rows it has already consumed;
# MAGIC   files rewritten by the erasure are irrelevant to it.
# MAGIC - **Job B** maintains a mirror in another table via an idempotent `MERGE` and **must** see the
# MAGIC   corrected values for `TRK-0007`.
# MAGIC
# MAGIC ### Question
# MAGIC Which options should Job A and Job B use, respectively?
# MAGIC
# MAGIC **A.** A: `ignoreChanges`; B: `skipChangeCommits`
# MAGIC
# MAGIC **B.** A: `skipChangeCommits`; B: `ignoreChanges`
# MAGIC
# MAGIC **C.** Both should use `ignoreDeletes`
# MAGIC
# MAGIC **D.** Both should set `maxFilesPerTrigger = 1` and enable `optimizeWrite`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 6 — **B**
# MAGIC
# MAGIC A Delta streaming source assumes an **append-only** table. Any `UPDATE`, `DELETE` or `MERGE`
# MAGIC rewrites data files, and the reader cannot tell a rewritten file from genuinely new data — so by
# MAGIC default it fails loudly rather than silently duplicating rows. The three options differ in what
# MAGIC they do with those rewritten files:
# MAGIC
# MAGIC | Option | Behaviour | Correct when |
# MAGIC |---|---|---|
# MAGIC | `ignoreDeletes` | Ignores commits that **only** delete data **at partition boundaries**. Fails on a delete inside a partition, and on any update. | Deletes always align to a partition column |
# MAGIC | `ignoreChanges` | Re-emits **all rows of every rewritten file**, including unchanged neighbours. Downstream sees duplicates. | Downstream is idempotent (a `MERGE` on a key) |
# MAGIC | `skipChangeCommits` | **Skips** change commits entirely — rewritten files are never emitted. | Downstream must not reprocess; changes are irrelevant |
# MAGIC
# MAGIC So:
# MAGIC - **Job A** must never reprocess → `skipChangeCommits`.
# MAGIC - **Job B** needs the corrected value and is idempotent → `ignoreChanges`.
# MAGIC
# MAGIC The trap in `ignoreChanges` is worth stating explicitly, because the exam tests it: it does **not**
# MAGIC emit only the changed row. If one row in a 100k-row file is updated, **all 100k rows are re-emitted**.
# MAGIC That is why it is only safe with an idempotent downstream. If you need genuinely-only-the-changes,
# MAGIC that is Change Data Feed — Scenario 7.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A** — the two are swapped. `skipChangeCommits` on Job B would mean the corrected `TRK-0007`
# MAGIC   row never propagates.
# MAGIC - **C — `ignoreDeletes` for both.** It does not cover the `UPDATE` at all, so both jobs would
# MAGIC   still fail. It is also only safe for partition-aligned deletes.
# MAGIC - **D** — `maxFilesPerTrigger` throttles ingest rate; it has no bearing on change commits.
# MAGIC   Pure distractor built from a plausible-sounding tuning knob.
# MAGIC
# MAGIC > `skipChangeCommits` supersedes `ignoreChanges` in newer runtimes and is the recommended default
# MAGIC > when you don't need the changed data. Both are set on the **read**, not the write.

# COMMAND ----------

# Job A -- never reprocess
job_a = (spark.readStream.format("delta")
    .option("skipChangeCommits", "true")
    .table(f"{CATALOG}.{SCHEMA}.silver_truck_current"))

# Job B -- needs corrections, downstream MERGE is idempotent
job_b = (spark.readStream.format("delta")
    .option("ignoreChanges", "true")
    .table(f"{CATALOG}.{SCHEMA}.silver_truck_current"))

print("Job A schema:", job_a.columns)
print("Job B schema:", job_b.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "Detected a data update … not supported" → the source table is no longer append-only
# MAGIC - "downstream must not reprocess" → `skipChangeCommits`
# MAGIC - "downstream is an idempotent MERGE" / "duplicates are tolerable" → `ignoreChanges`
# MAGIC - "only deletes, always on the partition column" → `ignoreDeletes`
# MAGIC - "I need only the rows that actually changed" → **Change Data Feed**, not these options

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 7 — Propagating only what actually changed
# MAGIC
# MAGIC `silver_truck_current` receives ~50 upserts per minute against 500 rows. A downstream gold
# MAGIC aggregate must be kept in sync. Reading the whole 500-row table each time is cheap here, but the
# MAGIC same pattern must scale to a 4-billion-row table, so the team wants **only the changes**.
# MAGIC
# MAGIC They enable Change Data Feed and read it. A colleague notices the row count is higher than the
# MAGIC number of operations performed, and that some rows look like "before" images.
# MAGIC
# MAGIC ### Question
# MAGIC Which statement about the CDF output is correct, and what must be done before merging it downstream?
# MAGIC
# MAGIC **A.** An `UPDATE` emits one row with `_change_type = 'update'`; merge directly.
# MAGIC
# MAGIC **B.** An `UPDATE` emits **two** rows — `update_preimage` and `update_postimage`. Filter to postimages/inserts/deletes and take the latest per key by `_commit_version` before merging.
# MAGIC
# MAGIC **C.** CDF must be enabled retroactively; historical versions are automatically backfilled with change data.
# MAGIC
# MAGIC **D.** `readChangeFeed` can only be used in batch mode, never streaming.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 7 — **B**
# MAGIC
# MAGIC CDF adds three metadata columns to whatever the table's own schema is:
# MAGIC
# MAGIC | Column | Values |
# MAGIC |---|---|
# MAGIC | `_change_type` | `insert`, `delete`, `update_preimage`, `update_postimage` |
# MAGIC | `_commit_version` | the Delta version that produced the change |
# MAGIC | `_commit_timestamp` | when that version was committed |
# MAGIC
# MAGIC An `UPDATE` or the matched branch of a `MERGE` emits **two** rows: the value before
# MAGIC (`update_preimage`) and after (`update_postimage`). That is why the count exceeds the number of
# MAGIC operations. Preimages exist for auditing and for aggregate maintenance (subtract the old value,
# MAGIC add the new); for a straight downstream upsert you want postimages, inserts and deletes only.
# MAGIC
# MAGIC Then, because a batch of CDF may contain **several changes to the same key**, you must reduce to
# MAGIC the **net final change per key** — `ROW_NUMBER()` over `PARTITION BY key ORDER BY _commit_version DESC`
# MAGIC (add `_commit_timestamp` or a sequence column as a tie-breaker within a version) — before the
# MAGIC `MERGE`. Same failure mode as Scenario 4: multiple source rows matching one target row.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A** — there is no `'update'` value for `_change_type`; and merging without net-change
# MAGIC   reduction will error.
# MAGIC - **C** — **CDF is not retroactive.** It records changes only from the version at which it was
# MAGIC   enabled. Reading a change feed starting before that version raises an error. This is a
# MAGIC   frequently-tested fact: enable it *at table creation* if you might ever need it
# MAGIC   (`TBLPROPERTIES (delta.enableChangeDataFeed = true)`).
# MAGIC - **D** — CDF works in both batch (`startingVersion` / `startingTimestamp`, optional `endingVersion`)
# MAGIC   and streaming (`spark.readStream ... .option("readChangeFeed", "true")`).
# MAGIC
# MAGIC ### Cost note
# MAGIC CDF writes extra data into `_change_data/` only when a commit rewrites files (updates/deletes/merges).
# MAGIC **Append-only commits generate no CDF files** — the appended files themselves serve as the feed.
# MAGIC So enabling CDF on an append-only bronze table is essentially free.

# COMMAND ----------

spark.sql(f"""
ALTER TABLE {CATALOG}.{SCHEMA}.silver_truck_current
SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# Generate some change activity, then read the feed
cdf = (spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 0)
    .table(f"{CATALOG}.{SCHEMA}.silver_truck_current"))

display(cdf.groupBy("_change_type", "_commit_version").count().orderBy("_commit_version"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### The correct downstream consumption pattern

# COMMAND ----------

def merge_cdf_to_gold(batch_df, batch_id):
    w = Window.partitionBy("truck_id").orderBy(
        F.col("_commit_version").desc(), F.col("_commit_timestamp").desc()
    )
    net = (batch_df
           .filter("_change_type IN ('insert', 'update_postimage', 'delete')")
           .withColumn("rn", F.row_number().over(w))
           .filter("rn = 1")
           .drop("rn"))

    (DeltaTable.forName(batch_df.sparkSession, f"{CATALOG}.{SCHEMA}.gold_truck_mirror").alias("t")
        .merge(net.alias("s"), "t.truck_id = s.truck_id")
        .whenMatchedDelete(condition="s._change_type = 'delete'")
        .whenMatchedUpdate(set={"home_depot": "s.home_depot", "event_ts": "s.event_ts"})
        .whenNotMatchedInsert(
            condition="s._change_type != 'delete'",
            values={"truck_id": "s.truck_id", "home_depot": "s.home_depot", "event_ts": "s.event_ts"})
        .execute())

# Streaming form of the CDF read:
# (spark.readStream.format("delta")
#    .option("readChangeFeed", "true")
#    .table("silver_truck_current")
#  .writeStream.foreachBatch(merge_cdf_to_gold)
#    .option("checkpointLocation", f"{CHECKPOINT_BASE}/s7_cdf").start())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "propagate only the rows that changed" → Change Data Feed
# MAGIC - "row count is double what I expected" → preimage + postimage
# MAGIC - "changes from before CDF was enabled" → not available; CDF is not retroactive
# MAGIC - "which version introduced this change" → `_commit_version` / `_commit_timestamp`
# MAGIC - CDF vs `ignoreChanges`: CDF = exact changed rows; `ignoreChanges` = whole rewritten files

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 8 — Four million files in the landing zone
# MAGIC
# MAGIC The telemetry landing directory has accumulated **4.2 million** small JSON files across
# MAGIC `year=/month=/day=` folders, growing by ~150k files/day. Auto Loader with default settings now
# MAGIC spends 12+ minutes before each micro-batch does any work, and cloud storage `LIST` charges have
# MAGIC become the largest line on the bill. Latency SLA is 5 minutes.
# MAGIC
# MAGIC ### Question
# MAGIC Which change addresses the root cause?
# MAGIC
# MAGIC **A.** Increase `cloudFiles.maxFilesPerTrigger` so more files are handled per batch.
# MAGIC
# MAGIC **B.** Enable file notification mode (`cloudFiles.useNotifications = true`), so new files are discovered from a queue rather than by listing.
# MAGIC
# MAGIC **C.** Switch the trigger from `processingTime="5 minutes"` to `availableNow`.
# MAGIC
# MAGIC **D.** Run `OPTIMIZE` on the landing directory to compact the small files.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 8 — **B**
# MAGIC
# MAGIC Auto Loader has two file-discovery mechanisms, and the entire question is about picking the right one:
# MAGIC
# MAGIC **Directory listing** (default) — lists the source path each micro-batch. Cost and latency grow
# MAGIC with the *total number of files in the directory*, not with the number of new ones. Fine up to
# MAGIC roughly the low thousands of files; it uses incremental listing on lexically-ordered paths where
# MAGIC it can, but at millions of files it dominates runtime.
# MAGIC
# MAGIC **File notification** — Auto Loader provisions a cloud notification service + queue
# MAGIC (SNS+SQS on AWS, Event Grid + Queue Storage on Azure, Pub/Sub on GCP). New files are announced;
# MAGIC discovery cost is **independent of directory size**. This is the documented answer for
# MAGIC "millions of files" and it scales to millions of files per hour.
# MAGIC
# MAGIC Points the exam attaches to this:
# MAGIC - Notification mode needs **cloud permissions** to create the queue/subscription, or you supply a
# MAGIC   pre-created queue via `cloudFiles.queueUrl`.
# MAGIC - Notification delivery is **not guaranteed to be complete**. Set
# MAGIC   `cloudFiles.backfillInterval` (e.g. `"1 day"`) so Auto Loader periodically does an async
# MAGIC   directory listing to catch anything the queue missed. Expect a question phrased as
# MAGIC   *"occasionally a file is never processed"* → the answer is `backfillInterval`.
# MAGIC - Switching modes is safe: state lives in the checkpoint's RocksDB file registry, so already-processed
# MAGIC   files are not reprocessed. Exactly-once file processing is preserved across the switch.
# MAGIC - `cloudFiles.includeExistingFiles = false` tells Auto Loader to process **only files arriving
# MAGIC   after the stream starts** — relevant when you don't want the 4.2M-file backlog.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A — `maxFilesPerTrigger`.** Raises *throughput per batch*, but the 12 minutes is spent in
# MAGIC   **discovery**, before any file is read. It doesn't touch the bottleneck (and raising it can
# MAGIC   make batches large enough to blow past the SLA in a different way).
# MAGIC - **C — `availableNow`.** Changes *when* batches run, not how files are found. Every run would
# MAGIC   still pay the listing cost.
# MAGIC - **D — `OPTIMIZE` on the landing directory.** `OPTIMIZE` is a **Delta** command; it cannot be
# MAGIC   run against a directory of raw JSON. Compacting *source* files is also generally not your
# MAGIC   pipeline's job — this distractor punishes pattern-matching on "small files problem".
# MAGIC
# MAGIC > Modern runtimes expose **managed file events** on a UC external location, which gives
# MAGIC > notification-grade scalability without you managing cloud resources. If it appears as an
# MAGIC > option for this scenario, it's also correct.

# COMMAND ----------

# Notification-mode read (requires cloud credentials/permissions; illustrative)
notification_reader = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/s8_schema")
    .option("cloudFiles.useNotifications", "true")     # queue-based discovery
    .option("cloudFiles.backfillInterval", "1 day")    # safety net for missed events
    .option("cloudFiles.includeExistingFiles", "true") # process the backlog too
    .option("cloudFiles.maxFilesPerTrigger", 5000)     # bound batch size
    .option("cloudFiles.inferColumnTypes", "true"))

print("Configured. Ingest-rate limits are mutually exclusive with each other:")
print("  cloudFiles.maxFilesPerTrigger  -> N files per micro-batch")
print("  cloudFiles.maxBytesPerTrigger  -> approx N bytes per micro-batch (soft max)")
print("  set only ONE; maxBytesPerTrigger is preferred for uneven file sizes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "millions of files" / "listing costs" / "discovery is slow" → file notification mode
# MAGIC - "a file was occasionally never processed" in notification mode → `cloudFiles.backfillInterval`
# MAGIC - "ignore everything already in the directory" → `cloudFiles.includeExistingFiles = false`
# MAGIC - "files vary wildly in size, batches are unbalanced" → `maxBytesPerTrigger` over `maxFilesPerTrigger`

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 9 — "Streaming" that only needs to run four times a day
# MAGIC
# MAGIC Finance consumes the telemetry-derived fuel report four times a day. The current job runs
# MAGIC continuously with `trigger(processingTime="30 seconds")` on an always-on cluster, which costs far
# MAGIC more than the business value.
# MAGIC
# MAGIC Requirements:
# MAGIC - Run on a schedule, process everything that has accumulated, then **shut the cluster down**.
# MAGIC - Keep incremental, exactly-once semantics — no reprocessing of already-ingested files.
# MAGIC - A single run may need to consume a large backlog without OOM-ing.
# MAGIC
# MAGIC ### Question
# MAGIC Which configuration is correct?
# MAGIC
# MAGIC **A.** `.trigger(once=True)` on a job cluster, keeping the same checkpoint.
# MAGIC
# MAGIC **B.** `.trigger(availableNow=True)` on a job cluster, keeping the same checkpoint.
# MAGIC
# MAGIC **C.** Convert to a batch read of the directory with `.read` and overwrite the target each run.
# MAGIC
# MAGIC **D.** `.trigger(continuous="1 second")` with a scheduled cluster restart.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 9 — **B**
# MAGIC
# MAGIC `Trigger.AvailableNow` processes **all currently available data, then stops** — the batch-like
# MAGIC execution of a streaming query. It is the standard answer for "incremental but scheduled".
# MAGIC
# MAGIC The distinction from `Trigger.Once` is the one being tested. `Once` processes everything in a
# MAGIC **single** micro-batch, ignoring `maxFilesPerTrigger` / `maxBytesPerTrigger` — a large backlog can
# MAGIC therefore OOM the cluster. `AvailableNow` processes the backlog in **multiple** micro-batches that
# MAGIC **respect** those rate limits, then terminates. `Trigger.Once` is deprecated in favour of it, and
# MAGIC requirement 3 ("large backlog without OOM") rules it out explicitly.
# MAGIC
# MAGIC The checkpoint is what preserves exactly-once across runs. It stores:
# MAGIC - **offsets/** — what the next batch intends to process (written before processing, WAL-style)
# MAGIC - **commits/** — which batches completed
# MAGIC - **state/** — aggregation/dedup state (RocksDB)
# MAGIC - **sources/** — for Auto Loader, the processed-file registry (RocksDB)
# MAGIC
# MAGIC Rules to memorise: one checkpoint per query; **never share** a checkpoint between two queries;
# MAGIC deleting it means full reprocessing; you cannot copy a checkpoint from one query to another to
# MAGIC "skip" data. Changing the query's stateful structure (adding a `groupBy` key, changing the
# MAGIC aggregation) generally makes the existing state incompatible.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A — `Trigger.Once`.** Right idea, but the single-batch behaviour violates the backlog
# MAGIC   requirement, and it's deprecated. Classic "almost correct" distractor.
# MAGIC - **C — batch read + overwrite.** Loses incrementality: you'd reprocess the whole directory each
# MAGIC   run, and overwrite destroys history. The checkpoint is exactly what you'd be throwing away.
# MAGIC - **D — continuous processing.** Continuous mode targets ~1 ms latency, is experimental, supports
# MAGIC   a restricted set of operations (no aggregations), and requires an always-on cluster — the exact
# MAGIC   cost problem the question asks you to fix.

# COMMAND ----------

(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/s9_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.maxBytesPerTrigger", "512m")   # respected by availableNow, ignored by once
    .load(TELEMETRY_PATH)
    .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
    .withColumn("fuel_alert", F.col("fuel_level_pct") < 15)
  .writeStream
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/s9_fuel")  # same ckpt every run
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.{SCHEMA}.silver_fuel_report"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Trigger comparison
# MAGIC | Trigger | Batches | Rate limits honoured | Terminates | Use for |
# MAGIC |---|---|---|---|---|
# MAGIC | `processingTime="30s"` | continuous, every 30s | yes | no | true streaming SLA |
# MAGIC | *(unspecified)* | as fast as possible | yes | no | default streaming |
# MAGIC | `availableNow=True` | **many**, then stop | **yes** | yes | scheduled incremental |
# MAGIC | `once=True` *(deprecated)* | **one**, then stop | **no** | yes | legacy |
# MAGIC | `continuous="1s"` | n/a, long-running tasks | n/a | no | ultra-low latency, limited ops |
# MAGIC
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "run on a schedule but stay incremental" / "shut down after processing" → `availableNow`
# MAGIC - "large backlog" + "must respect maxFilesPerTrigger" → `availableNow`, **not** `once`
# MAGIC - "avoid reprocessing" → keep the checkpoint location stable
# MAGIC - "sub-second latency, no aggregations" → continuous processing

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Scenario 10 — The state store that ate the cluster
# MAGIC
# MAGIC Devices retransmit on flaky links, so ~15% of telemetry records are exact duplicates of an earlier
# MAGIC record (same `event_id`). The engineer deduplicates:
# MAGIC ```python
# MAGIC events.dropDuplicates(["event_id"])
# MAGIC ```
# MAGIC After nine days the job's state store is 340 GB, micro-batch duration has grown from 4s to 90s,
# MAGIC and the driver is intermittently OOM-ing during checkpointing.
# MAGIC
# MAGIC Business fact: a retransmission never arrives more than **30 minutes** after the original.
# MAGIC `event_id` is **not** a timestamp column.
# MAGIC
# MAGIC ### Question
# MAGIC Which change bounds the state while still removing the duplicates?
# MAGIC
# MAGIC **A.** `.dropDuplicates(["event_id", "event_ts"])` — adding the timestamp lets the engine expire state.
# MAGIC
# MAGIC **B.** `.withWatermark("event_ts", "30 minutes").dropDuplicatesWithinWatermark(["event_id"])`
# MAGIC
# MAGIC **C.** Enable RocksDB as the state store provider; that alone bounds state size.
# MAGIC
# MAGIC **D.** Replace with `.distinct()` and set `spark.sql.shuffle.partitions` higher.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Answer 10 — **B**
# MAGIC
# MAGIC `dropDuplicates` **without a watermark** must remember every key it has ever seen, forever. That is
# MAGIC the 340 GB. A watermark is what authorises the engine to evict old keys.
# MAGIC
# MAGIC The subtlety — and the reason this is a Professional-level item — is *which* dedup operator.
# MAGIC - `withWatermark(...).dropDuplicates(["event_id", "event_ts"])` works only if the duplicate
# MAGIC   carries the **identical** `event_ts`. If the retransmission is stamped even a millisecond
# MAGIC   differently, the composite key differs and the duplicate survives. Including the event-time
# MAGIC   column in the dedup key is exactly what option **A** proposes, and it is a real anti-pattern.
# MAGIC - `dropDuplicatesWithinWatermark(["event_id"])` (Spark 3.5 / DBR 14.0+) deduplicates on
# MAGIC   `event_id` **alone** while using the watermark purely to bound how long the key is retained.
# MAGIC   It is designed for exactly this shape: "duplicates arrive within N minutes, but their
# MAGIC   timestamps may differ." The watermark delay should be set to the maximum expected gap — 30 minutes.
# MAGIC
# MAGIC ### Why the others fail
# MAGIC - **A** — bounds state, but only catches duplicates whose timestamps match exactly. It quietly
# MAGIC   fails the actual dedup requirement.
# MAGIC - **C — RocksDB.** RocksDB **is** the right thing to enable for large state (it keeps state
# MAGIC   off-heap on local disk, avoiding JVM GC pressure and driver OOM, and supports changelog
# MAGIC   checkpointing for faster commits) — but it changes *where* state lives, not *how much* there
# MAGIC   is. Unbounded state is still unbounded. It's a genuinely good supplementary action and a
# MAGIC   tempting wrong answer.
# MAGIC - **D — `.distinct()`.** Semantically the same unbounded global dedup; `shuffle.partitions`
# MAGIC   changes parallelism, not retention.
# MAGIC
# MAGIC ### Related facts the exam pairs with this
# MAGIC - `spark.sql.streaming.stateStore.providerClass` →
# MAGIC   `com.databricks.sql.streaming.state.RocksDBStateStoreProvider` (default on recent DBR).
# MAGIC - **`spark.sql.shuffle.partitions` fixes the number of state-store partitions and cannot be
# MAGIC   changed after a stateful query starts** without invalidating the checkpoint. Set it
# MAGIC   deliberately at the start — a common exam gotcha.
# MAGIC - Monitor state via `StreamingQueryProgress`: `stateOperators[].numRowsTotal`,
# MAGIC   `numRowsUpdated`, `memoryUsedBytes`, and the `watermark` field in `eventTime`.
# MAGIC - **Multiple watermarks:** with two streaming inputs, the query uses the **minimum** of the
# MAGIC   input watermarks by default (`spark.sql.streaming.multipleWatermarkPolicy = min|max`).

# COMMAND ----------

deduped = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_BASE}/s10_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(TELEMETRY_PATH)
    .withColumn("event_ts", F.col("event_ts").cast("timestamp"))
    .withWatermark("event_ts", "30 minutes")
    .dropDuplicatesWithinWatermark(["event_id"]))

(deduped.writeStream
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/s10_dedup")
    .trigger(availableNow=True)
    .toTable(f"{CATALOG}.{SCHEMA}.silver_telemetry_deduped"))

# COMMAND ----------

# Inspect the state metrics the exam asks you to interpret
import json
q = [q for q in spark.streams.active]
if q:
    print(json.dumps(q[0].lastProgress.get("stateOperators", []), indent=2))
else:
    print("No active streams -- run a processingTime-triggered query to observe live state metrics.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Exam trigger phrases → answer
# MAGIC - "state grows without bound" → missing watermark on the stateful operator
# MAGIC - "duplicates have slightly different timestamps" → `dropDuplicatesWithinWatermark`
# MAGIC - "driver OOM / GC pressure with large state" → RocksDB state store
# MAGIC - "cannot change after the query has started" → `spark.sql.shuffle.partitions` on stateful queries
# MAGIC - "two streaming inputs, which watermark applies" → the minimum, by default

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Answer key
# MAGIC
# MAGIC | # | Answer | One-line rule |
# MAGIC |---|---|---|
# MAGIC | 1 | **B** | Schema evolution is two-sided: `addNewColumns` on read **+** `mergeSchema` on write |
# MAGIC | 2 | **B** | Ties in the sequence key are non-deterministic → `SEQUENCE BY STRUCT(ts, seq)` |
# MAGIC | 3 | **A** | Type 2 + `APPLY AS DELETE WHEN` + `TRACK HISTORY ON * EXCEPT (...)` |
# MAGIC | 4 | **B** | `foreachBatch` + dedupe-then-`MERGE`; idempotency via guard or `txnAppId`/`txnVersion` |
# MAGIC | 5 | **B** | Watermark goes **before** the `groupBy`; append needs it for stateful aggs |
# MAGIC | 6 | **B** | `skipChangeCommits` = ignore rewrites; `ignoreChanges` = re-emit rewritten files |
# MAGIC | 7 | **B** | Updates emit pre+post images; reduce to net change per key before merging |
# MAGIC | 8 | **B** | Millions of files → file notification mode (+ `backfillInterval`) |
# MAGIC | 9 | **B** | `availableNow` honours rate limits and terminates; `once` does not |
# MAGIC | 10 | **B** | Bound dedup state with `dropDuplicatesWithinWatermark`, not a composite key |
# MAGIC
# MAGIC ### Study note for the cohort
# MAGIC Every distractor in this set was built the way the real exam builds them: **right concept, wrong
# MAGIC placement** (S5C), **right clause, wrong variant** (S3B, S9A), **half the fix** (S1C), **correct
# MAGIC but irrelevant to the bottleneck** (S8A, S10C). When two options both look right, find the
# MAGIC constraint in the stem that only one of them satisfies — it is always there.
