# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup & Truck Telemetry Data Generator
# MAGIC
# MAGIC **Course:** Databricks Certified Data Engineer Professional — scenario prep
# MAGIC **Domain:** FleetOps — a logistics company streaming telemetry from 500 long-haul trucks.
# MAGIC
# MAGIC This notebook creates the catalog/schema/volumes and generates landing files in **waves**.
# MAGIC Each wave is deliberately designed to trigger an exam behaviour:
# MAGIC
# MAGIC | Wave | What it produces | Which scenario it feeds |
# MAGIC |---|---|---|
# MAGIC | 1 | Clean telemetry JSON, stable schema | S1, S8, S9 |
# MAGIC | 2 | **New columns appear** (`driver_id`, `harsh_braking_events`, nested `diagnostics`) | S1 (schema evolution + mergeSchema) |
# MAGIC | 3 | **Bad types** (`speed_kph` arrives as a string) | S1 (rescued data column) |
# MAGIC | 4 | **Late + out-of-order** events | S5, S10 (watermarks, dedup) |
# MAGIC | 5 | Fleet dimension **CDC feed** with `INSERT/UPDATE/DELETE` and **tied timestamps** | S2, S3, S4, S7 |
# MAGIC
# MAGIC Run this notebook **top to bottom once**, then use the widget-driven cells to emit
# MAGIC extra waves on demand while the streams in notebook 01 are running.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "1. Catalog")
dbutils.widgets.text("schema", "de_pro_prep", "2. Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")

BASE = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
TELEMETRY_PATH = f"{BASE}/truck_telemetry"
FLEET_CDC_PATH = f"{BASE}/fleet_master_cdc"
CHECKPOINT_BASE = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"

spark.sql(f"USE {CATALOG}.{SCHEMA}")

print(f"Catalog/Schema : {CATALOG}.{SCHEMA}")
print(f"Telemetry      : {TELEMETRY_PATH}")
print(f"Fleet CDC      : {FLEET_CDC_PATH}")
print(f"Checkpoints    : {CHECKPOINT_BASE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generator helpers
# MAGIC
# MAGIC We write plain newline-delimited JSON with `dbutils.fs.put` so that **each call produces
# MAGIC exactly one new file** — which is what makes Auto Loader's file-per-file behaviour easy
# MAGIC to observe (`cloudFiles.maxFilesPerTrigger`, `_metadata.file_name`, etc.).

# COMMAND ----------

import json, random, time
from datetime import datetime, timedelta, timezone

random.seed(42)

DEPOTS = ["BLR-01", "CHN-02", "HYD-03", "PUN-04", "DEL-05"]
TRUCK_IDS = [f"TRK-{i:04d}" for i in range(1, 51)]


def _now_utc():
    return datetime.now(timezone.utc)


def _write_json_file(path, records, tag):
    """Write one newline-delimited JSON file into the landing zone."""
    fname = f"{tag}_{int(time.time() * 1000)}.json"
    payload = "\n".join(json.dumps(r) for r in records)
    dbutils.fs.put(f"{path}/{fname}", payload, overwrite=True)
    print(f"  wrote {len(records):>4} records -> {fname}")
    return fname


def generate_telemetry(
    num_records=200,
    add_new_columns=False,
    corrupt_types=False,
    late_events=False,
    duplicate_pct=0.0,
    tag="telemetry",
):
    """
    add_new_columns : emit driver_id, harsh_braking_events and a nested diagnostics struct
    corrupt_types   : emit speed_kph as a STRING for ~10% of rows  -> lands in _rescued_data
    late_events     : back-date ~20% of rows by 30-90 minutes      -> exercises watermarks
    duplicate_pct   : re-emit a fraction of rows verbatim          -> exercises dedup
    """
    base_ts = _now_utc()
    records = []

    for i in range(num_records):
        ts = base_ts - timedelta(seconds=random.randint(0, 120))
        if late_events and random.random() < 0.2:
            ts = ts - timedelta(minutes=random.randint(30, 90))

        speed = round(random.uniform(0, 105), 1)
        rec = {
            "event_id": f"EV-{int(time.time()*1000)}-{i}",
            "truck_id": random.choice(TRUCK_IDS),
            "event_ts": ts.isoformat(),
            "latitude": round(random.uniform(12.8, 13.2), 6),
            "longitude": round(random.uniform(77.4, 77.8), 6),
            "speed_kph": speed,
            "engine_temp_c": round(random.uniform(70, 115), 1),
            "fuel_level_pct": round(random.uniform(5, 100), 1),
            "odometer_km": random.randint(50_000, 400_000),
        }

        if corrupt_types and random.random() < 0.10:
            rec["speed_kph"] = f"{speed} kph"  # STRING where a DOUBLE was inferred

        if add_new_columns:
            rec["driver_id"] = f"DRV-{random.randint(100, 199)}"
            rec["harsh_braking_events"] = random.randint(0, 4)
            rec["diagnostics"] = {
                "tire_pressure_psi": round(random.uniform(28, 36), 1),
                "dtc_code": random.choice([None, "P0128", "P0300", "P0420"]),
                "battery_v": round(random.uniform(11.8, 14.4), 2),
            }

        records.append(rec)

    if duplicate_pct > 0:
        dupes = random.sample(records, int(len(records) * duplicate_pct))
        records.extend(dupes)
        random.shuffle(records)

    return _write_json_file(TELEMETRY_PATH, records, tag)

# COMMAND ----------

def generate_fleet_cdc(include_tied_timestamps=True, tag="fleet_cdc"):
    """
    Emits a change feed for the fleet dimension.

    Columns: truck_id, driver_name, home_depot, status, operation,
             sequence_num, updated_at

    IMPORTANT for Scenario 2:
    when include_tied_timestamps=True, TRK-0001 receives TWO changes that share the
    exact same `updated_at` but different `sequence_num`. SEQUENCE BY updated_at alone
    is non-deterministic here; SEQUENCE BY STRUCT(updated_at, sequence_num) is not.
    """
    now = _now_utc()
    seq = int(time.time())
    records = []

    def rec(truck, driver, depot, status, op, seq_num, ts):
        return {
            "truck_id": truck,
            "driver_name": driver,
            "home_depot": depot,
            "status": status,
            "operation": op,
            "sequence_num": seq_num,
            "updated_at": ts.isoformat(),
        }

    # ---- ordinary inserts -------------------------------------------------
    for i in range(2, 8):
        t = f"TRK-{i:04d}"
        records.append(
            rec(t, f"Driver {i}", random.choice(DEPOTS), "ACTIVE", "INSERT",
                seq + i, now + timedelta(seconds=i))
        )

    # ---- an update and a delete ------------------------------------------
    records.append(rec("TRK-0003", "Driver 3", "HYD-03", "MAINTENANCE", "UPDATE",
                       seq + 20, now + timedelta(seconds=20)))
    records.append(rec("TRK-0005", "Driver 5", "PUN-04", "RETIRED", "DELETE",
                       seq + 21, now + timedelta(seconds=21)))

    # ---- the tie: two changes, identical updated_at ------------------------
    if include_tied_timestamps:
        tied_ts = now + timedelta(seconds=30)
        records.append(rec("TRK-0001", "Anita Rao", "BLR-01", "ACTIVE", "UPDATE",
                           seq + 30, tied_ts))
        records.append(rec("TRK-0001", "Anita Rao", "CHN-02", "IN_TRANSIT", "UPDATE",
                           seq + 31, tied_ts))   # <-- the true winner

    random.shuffle(records)  # arrive out of order, as a real CDC feed would
    return _write_json_file(FLEET_CDC_PATH, records, tag)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wave 1 — clean telemetry (stable schema)

# COMMAND ----------

for _ in range(3):
    generate_telemetry(num_records=200, tag="w1")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wave 5 — fleet dimension CDC feed
# MAGIC Run this **before** starting the DLT pipeline in notebook `02`.

# COMMAND ----------

generate_fleet_cdc()

# COMMAND ----------

# MAGIC %md
# MAGIC ## On-demand waves
# MAGIC Run these individually *while a stream is active* to watch the behaviour the exam asks about.

# COMMAND ----------

# WAVE 2 — new columns appear. Watch a stream in `addNewColumns` mode STOP with
# UnknownFieldException, then succeed on restart.
generate_telemetry(num_records=150, add_new_columns=True, tag="w2_newcols")

# COMMAND ----------

# WAVE 3 — type drift. speed_kph arrives as a string for ~10% of rows.
# In `rescue` mode these values land in _rescued_data instead of failing the stream.
generate_telemetry(num_records=150, add_new_columns=True, corrupt_types=True, tag="w3_badtypes")

# COMMAND ----------

# WAVE 4 — late, out-of-order and duplicated events, for watermark + dedup scenarios.
generate_telemetry(num_records=300, late_events=True, duplicate_pct=0.15, tag="w4_late")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset helper
# MAGIC Nukes tables, checkpoints and landing files so students can re-run cleanly.

# COMMAND ----------

def reset_everything(drop_landing=True):
    for t in spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect():
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.{t.tableName}")
    dbutils.fs.rm(CHECKPOINT_BASE, True)
    dbutils.fs.mkdirs(CHECKPOINT_BASE)
    if drop_landing:
        dbutils.fs.rm(TELEMETRY_PATH, True)
        dbutils.fs.rm(FLEET_CDC_PATH, True)
    print("reset complete")

# reset_everything()
