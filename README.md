# FleetOps — DE Professional Scenario Lab

Scenario-based exam preparation covering **Auto Loader · Structured Streaming · DLT · CDC**,
built around a single running domain (truck telemetry for a logistics fleet) so students carry
one mental model across all four topics.

## Files

| File | Type | Purpose |
|---|---|---|
| `00_setup_truck_telemetry.py` | Notebook | Creates catalog/schema/volumes and generates landing files in **5 waves**, each engineered to trigger a specific exam behaviour (schema drift, type drift, late events, tied CDC timestamps) |
| `01_exam_scenarios_master.py` | Notebook | **Main deliverable** — 10 scenarios, each with question → answer + full distractor analysis → working code → exam trigger phrases. Answer key at the end |
| `02_dlt_cdc_pipeline.py` | DLT source (Python) | Runnable pipeline: Auto Loader → expectations → `apply_changes` SCD1 & SCD2 with `sequence_by=struct(...)` |
| `03_dlt_cdc_pipeline_sql.sql` | DLT source (SQL) | Same logic in SQL, since the exam tests both syntaxes and clause order |
| `04_rapid_fire_and_cheatsheet.py` | Notebook | 20 rapid-fire stems + defaults cheat sheet + a 3-hour session plan |

## Setup

1. Import all files into a Databricks workspace folder (Workspace → Import → drag the folder, or
   `databricks workspace import-dir`). The `.py` files carry the `# Databricks notebook source`
   header, so they import as notebooks with cell boundaries intact.
2. Open `00_setup_truck_telemetry.py`, set the `catalog` and `schema` widgets, **Run All**.
3. Work through `01_exam_scenarios_master.py`. Same widget values.
4. For Scenarios 2 and 3, create a pipeline (Workflows → Pipelines) with `02` **or** `03` as source,
   configuration key `source_path = /Volumes/<catalog>/<schema>/landing`, and start it.
5. Finish with `04`.

Requires DBR 14.0+ (for `dropDuplicatesWithinWatermark`) and Unity Catalog for the volumes.
Everything runs on a small single-node cluster; total data volume is a few MB.

## Scenario → topic map

| # | Topic |
|---|---|
| 1 | Auto Loader schema evolution modes + `mergeSchema` on the write |
| 2 | `SEQUENCE BY` vs `SEQUENCE BY STRUCT(...)` — tie-breaking in CDC |
| 3 | SCD Type 1 vs 2, `APPLY AS DELETE` vs `APPLY AS TRUNCATE`, `TRACK HISTORY ON` |
| 4 | `foreachBatch` + `MERGE`, dedupe-before-merge, `txnAppId`/`txnVersion` |
| 5 | Watermarks, watermark placement, output modes |
| 6 | `ignoreChanges` vs `skipChangeCommits` vs `ignoreDeletes` |
| 7 | Change Data Feed — preimage/postimage, net change per key |
| 8 | Directory listing vs file notification, `backfillInterval` |
| 9 | `Trigger.AvailableNow` vs `Trigger.Once`, checkpoint anatomy |
| 10 | `dropDuplicatesWithinWatermark`, RocksDB, state growth |

## Design note

Every distractor is built the way the real exam builds them — right concept in the wrong position,
right clause in the wrong variant, half the fix, or a correct statement that doesn't address the
stated bottleneck. The distractor analysis in each answer cell is the actual teaching content;
the correct answer alone teaches very little.
