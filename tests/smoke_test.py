"""End-to-end smoke test on the real data: every layer, GDPR, reconciliation, serving, ML.

Run after the DAG (it is also the DAG's last task):
  docker compose exec airflow bash -c "cd /opt/jobs && /opt/spark/bin/spark-submit /opt/tests/smoke_test.py"
"""
import json
import sys
import urllib.request
from functools import reduce

import psycopg2
from pyspark.sql import functions as F

from common.config import PG_PROPS, path
from common.spark import get_spark
from common.transforms import QUALITY_RULES, pseudonymize

spark = get_spark("smoke-test")
FAILURES = []
PII_COLUMNS = {"full_name", "phone", "license_number", "driver_id"}


def check(name: str, condition: bool, detail: str = "") -> None:
    print(("PASS " if condition else "FAIL ") + name + (f"  ({detail})" if detail else ""), flush=True)
    if not condition:
        FAILURES.append(name)


def delta(layer: str, table: str):
    return spark.read.format("delta").load(path(layer, table))


def sql(query: str):
    with psycopg2.connect(host="postgres", dbname="serving", user=PG_PROPS["user"],
                          password=PG_PROPS["password"]) as conn, conn.cursor() as cur:
        cur.execute(query)
        return cur.fetchone()


# Bronze -> Silver: nothing lost, quality and uniqueness hold.
bronze, silver = delta("bronze", "trips_batch").count(), delta("silver", "trips")
silver_n, quarantine_n = silver.count(), delta("silver", "trips_quarantine").count()
check("bronze = silver + quarantine (+ duplicates)", 0 <= bronze - silver_n - quarantine_n <= bronze * 0.001,
      f"{bronze:,} = {silver_n:,} + {quarantine_n:,} + {bronze - silver_n - quarantine_n:,}")
all_rules = reduce(lambda a, b: a & b, [F.coalesce(F.expr(e), F.lit(False)) for e in QUALITY_RULES.values()])
check("no silver row breaks a quality rule", silver.filter(~all_rules).count() == 0)
check("trip_key unique in silver", silver.select("trip_key").distinct().count() == silver_n)

# GDPR: no direct PII after Bronze; erased drivers are gone everywhere.
for layer, table in [("silver", "trips"), ("silver", "trips_live"), ("silver", "drivers"),
                     ("gold", "fact_trips"), ("gold", "zone_hourly"), ("gold", "demand_features")]:
    leaked = PII_COLUMNS & set(delta(layer, table).columns)
    check(f"no PII column in {layer}.{table}", not leaked, ", ".join(leaked))
erased = [r["driver_key"] for r in delta("gdpr", "erasure_log").select("driver_key").distinct().collect()]
cdc_keys = (delta("bronze", "drivers_cdc")
            .withColumn("driver_id", F.coalesce(F.get_json_object("value", "$.after.driver_id"),
                                                F.get_json_object("value", "$.before.driver_id")))
            .select(pseudonymize("driver_id").alias("driver_key")))
live_keys = (delta("bronze", "trips_live")
             .select(F.get_json_object("value", "$.driver_id").alias("driver_id"))
             .select(pseudonymize("driver_id").alias("driver_key")))
# Control: an active driver IS found the same way, so the absence checks below are meaningful.
active = delta("silver", "drivers").select("driver_key").first()["driver_key"]
check("hashing matches the pipeline (control)", cdc_keys.filter(F.col("driver_key") == active).count() > 0)
for name, df in [("bronze.drivers_cdc", cdc_keys), ("bronze.trips_live", live_keys),
                 ("silver.drivers", delta("silver", "drivers")), ("silver.trips_live", delta("silver", "trips_live"))]:
    left = df.filter(F.col("driver_key").isin(erased)).count() if erased else 0
    check(f"{len(erased)} erased drivers absent from {name}", left == 0, f"{left} rows left")

# Gold reconciles with Silver (Lambda: batch part of zone_hourly = Silver).
cube_total = sql("SELECT trips FROM trips_cube WHERE grouping_level = 15")[0]
check("cube grand total = silver trips", cube_total == silver_n, f"{cube_total:,} vs {silver_n:,}")
batch_total = delta("gold", "zone_hourly").filter("source = 'batch'").agg(F.sum("trips")).first()[0]
check("zone_hourly batch total = silver trips", batch_total == silver_n, f"{batch_total:,}")

# Serving layer and ML.
for table in ["zone_hourly", "trips_cube", "dim_zone", "demand_forecast", "demand_backtest", "model_runs"]:
    n = sql(f"SELECT count(*) FROM {table}")[0]
    check(f"serving.{table} filled", n > 0, f"{n:,} rows")
model = json.load(urllib.request.urlopen(
    "http://mlflow:5000/api/2.0/mlflow/registered-models/get?name=taxi-demand"))["registered_model"]
check("model taxi-demand registered", bool(model.get("latest_versions")))
version, mae, r2 = sql("SELECT version, mae, r2 FROM model_runs ORDER BY version DESC LIMIT 1")
check(f"model v{version} is accurate (R2 > 0.9)", r2 > 0.9, f"MAE {mae:.2f}, R2 {r2:.3f}")

print(f"\n{len(FAILURES)} check(s) failed: {FAILURES}" if FAILURES else "\nall smoke checks passed")
sys.exit(1 if FAILURES else 0)
