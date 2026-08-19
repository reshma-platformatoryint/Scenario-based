# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Rapid-Fire Round & Defaults Cheat Sheet
# MAGIC
# MAGIC Use this at the end of the session. 20 one-line stems, answers in the following cell.
# MAGIC The exam rewards recall of *defaults* more than most candidates expect.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rapid-fire questions
# MAGIC
# MAGIC 1. Auto Loader is given `cloudFiles.schemaLocation` but no explicit schema. What is the schema evolution mode?
# MAGIC 2. Which evolution mode produces **no** `_rescued_data` column?
# MAGIC 3. A file was already processed, then modified in place. Does Auto Loader reprocess it?
# MAGIC 4. Can `cloudFiles.maxFilesPerTrigger` and `cloudFiles.maxBytesPerTrigger` be set together?
# MAGIC 5. Which trigger ignores rate limits and processes everything in one batch?
# MAGIC 6. Delta streaming sink: which output modes are supported?
# MAGIC 7. `foreachBatch` vs `foreach` — what does each receive?
# MAGIC 8. What guarantee does `foreachBatch` give by default, and how do you upgrade it?
# MAGIC 9. Two sinks written inside one `foreachBatch` — what two things must you do?
# MAGIC 10. Where must `withWatermark` be placed relative to `groupBy`?
# MAGIC 11. Which output mode never evicts state?
# MAGIC 12. Query with two streaming inputs: which watermark applies by default?
# MAGIC 13. Can you change `spark.sql.shuffle.partitions` after a stateful streaming query has started?
# MAGIC 14. `_change_type` — list all four possible values.
# MAGIC 15. Does enabling CDF give you change data for versions committed before it was enabled?
# MAGIC 16. Does an append-only commit write files under `_change_data/`?
# MAGIC 17. `ignoreChanges` — how much data is re-emitted when one row in a file is updated?
# MAGIC 18. Which `APPLY AS ...` clause is valid **only** with SCD Type 1?
# MAGIC 19. Can you `STREAM()` from an `APPLY CHANGES` target?
# MAGIC 20. Which DLT expectation keeps the violating record **and** lets the pipeline continue?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rapid-fire answers
# MAGIC
# MAGIC 1. `addNewColumns` — the default when a schema location is provided and no schema is supplied.
# MAGIC 2. `none`. All other modes populate `_rescued_data`.
# MAGIC 3. **No.** Auto Loader tracks files by path in its RocksDB registry and processes each **once**.
# MAGIC    Modifying a file in place means the change is never picked up — write a new file instead.
# MAGIC    (`cloudFiles.allowOverwrites = true` changes this, at the cost of possible duplicates.)
# MAGIC 4. Yes, can be used, When used together with cloudFiles.maxFilesPerTrigger, Databricks consumes up to the lower limit of cloudFiles.maxFilesPerTrigger or cloudFiles.maxBytesPerTrigger, whichever is reached first. 
# MAGIC 5. `Trigger.Once` (deprecated). `Trigger.AvailableNow` uses multiple batches and honours limits.
# MAGIC 6. **Append** and **complete** only. Update requires `foreachBatch`.
# MAGIC 7. `foreachBatch` → the whole micro-batch as a **batch DataFrame** + `batchId`.
# MAGIC    `foreach` → **one record at a time** via a `ForeachWriter` (`open`/`process`/`close`).
# MAGIC 8. At-least-once. Upgrade with an idempotent `MERGE`, or `txnAppId` + `txnVersion = batchId`.
# MAGIC 9. `cache()` the batch DataFrame (it is recomputed per action), and give each sink its **own**
# MAGIC    `txnAppId` — sharing one causes the second write to be skipped as a duplicate.
# MAGIC 10. **Before** it, on the DataFrame, using the same event-time column.
# MAGIC 11. `complete`.
# MAGIC 12. The **minimum** of the input watermarks. Controlled by
# MAGIC     `spark.sql.streaming.multipleWatermarkPolicy` (`min` default, `max` available).
# MAGIC 13. **No** — it fixes the number of state-store partitions for the life of the checkpoint.
# MAGIC 14. `insert`, `delete`, `update_preimage`, `update_postimage`.
# MAGIC 15. **No.** CDF is not retroactive; reading from an earlier version errors.
# MAGIC 16. **No.** The appended data files themselves serve as the change data — CDF on an append-only
# MAGIC     table costs essentially nothing.
# MAGIC 17. **Every row of every rewritten file** — not just the changed row. Safe only downstream of an
# MAGIC     idempotent operation.
# MAGIC 18. `APPLY AS TRUNCATE WHEN` (a full-table truncate marker). `APPLY AS DELETE WHEN` works with both.
# MAGIC 19. **No.** It is updated in place; read it with `dlt.read` / `live.<table>` as a batch source.
# MAGIC 20. `@dlt.expect` (SQL: an `EXPECT` constraint with **no** `ON VIOLATION` clause).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Defaults & configuration cheat sheet
# MAGIC
# MAGIC ### Auto Loader
# MAGIC | Option | Default | Note |
# MAGIC |---|---|---|
# MAGIC | `cloudFiles.schemaEvolutionMode` | `addNewColumns` (with schemaLocation) / `none` (explicit schema) | |
# MAGIC | `cloudFiles.inferColumnTypes` | `false` — everything STRING for JSON/CSV | |
# MAGIC | `cloudFiles.useNotifications` | `false` (directory listing) | |
# MAGIC | `cloudFiles.includeExistingFiles` | `true` | |
# MAGIC | `cloudFiles.allowOverwrites` | `false` | |
# MAGIC | `cloudFiles.maxFilesPerTrigger` | 1000 | mutually exclusive with maxBytes |
# MAGIC | `cloudFiles.maxBytesPerTrigger` | unset | soft max |
# MAGIC | `cloudFiles.backfillInterval` | unset | set it in notification mode |
# MAGIC | rescued column name | `_rescued_data` | override with `cloudFiles.rescuedDataColumn` |
# MAGIC
# MAGIC ### Structured Streaming
# MAGIC | Setting | Default |
# MAGIC |---|---|
# MAGIC | trigger | as fast as possible (micro-batch) |
# MAGIC | `spark.sql.shuffle.partitions` | 200 — set deliberately for stateful queries |
# MAGIC | state store provider | RocksDB on recent DBR |
# MAGIC | `spark.sql.streaming.multipleWatermarkPolicy` | `min` |
# MAGIC | Delta source `maxFilesPerTrigger` | 1000 |
# MAGIC | `asyncProgressTrackingEnabled` | `false` |
# MAGIC
# MAGIC ### Delta / CDC
# MAGIC | Setting | Default |
# MAGIC |---|---|
# MAGIC | `delta.enableChangeDataFeed` | `false` — not retroactive |
# MAGIC | `delta.deletedFileRetentionDuration` | 7 days (governs `VACUUM`) |
# MAGIC | `delta.logRetentionDuration` | 30 days (governs time travel) |
# MAGIC | `VACUUM` retention | 7 days; shorter requires disabling the safety check |
# MAGIC | `delta.autoOptimize.optimizeWrite` / `autoCompact` | off unless set |
# MAGIC | `spark.databricks.delta.schema.autoMerge.enabled` | `false` |
# MAGIC | SCD2 columns | `__START_AT`, `__END_AT` (`__END_AT IS NULL` = current) |
# MAGIC
# MAGIC ### Checkpoint contents
# MAGIC `offsets/` (WAL of intended batches) · `commits/` (completed batches) · `state/` (RocksDB) ·
# MAGIC `sources/` (Auto Loader file registry) · `metadata/` (query id).
# MAGIC One checkpoint per query. Never shared. Deleting it = full reprocessing.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Suggested 3-hour session plan
# MAGIC
# MAGIC | Time | Activity |
# MAGIC |---|---|
# MAGIC | 0:00–0:15 | Run notebook `00`, walk the landing zone and the wave design |
# MAGIC | 0:15–1:00 | Scenarios 1, 8, 9 — Auto Loader block. Live-run Wave 2 and watch the failure/restart |
# MAGIC | 1:00–1:45 | Scenarios 5, 10, 4 — Structured Streaming block. Show state metrics in the SQ UI |
# MAGIC | 1:45–2:00 | Break |
# MAGIC | 2:00–2:45 | Scenarios 2, 3 — start the DLT pipeline from `02`/`03`, inspect the SCD2 table |
# MAGIC | 2:45–3:00 | Scenarios 6, 7 + rapid-fire round |
# MAGIC
# MAGIC **Facilitation tip:** for each scenario, have students vote on an option *before* revealing the
# MAGIC answer, then ask a volunteer to defend a distractor. The distractor discussion is where the exam
# MAGIC skill actually forms — recognising "right concept, wrong placement" is the whole game.
