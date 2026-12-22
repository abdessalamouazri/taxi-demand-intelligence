"""Unit tests of the shared batch/stream transforms (common/transforms.py) on tiny DataFrames.

Run (local Spark, no cluster needed):
  docker compose exec -e SPARK_MASTER=local[1] airflow bash -c \
    "cd /opt/jobs && /opt/spark/bin/spark-submit /opt/tests/test_transforms.py"
"""
import os
import sys
from datetime import datetime

from pyspark.sql import functions as F

from common.spark import get_spark
from common.transforms import QUALITY_RULES, normalize_trips, pseudonymize, split_valid

spark = get_spark("unit-tests", cores=1)
FAILURES = []


def check(name: str, condition: bool) -> None:
    print(("PASS " if condition else "FAIL ") + name, flush=True)
    if not condition:
        FAILURES.append(name)


def trip(**overrides) -> dict:
    """A valid raw TLC row; tests override one field to break one rule."""
    row = {"VendorID": 2, "tpep_pickup_datetime": datetime(2024, 3, 1, 8, 0),
           "tpep_dropoff_datetime": datetime(2024, 3, 1, 8, 20), "passenger_count": 1,
           "trip_distance": 3.2, "PULocationID": 161, "DOLocationID": 236, "payment_type": 1,
           "fare_amount": 18.0, "tip_amount": 4.0, "total_amount": 26.5}
    return row | overrides


# Each case breaks exactly one rule and must be quarantined with that rule's name.
BROKEN = {
    "fare_non_negative": trip(fare_amount=-5.0),
    "positive_distance": trip(trip_distance=0.0),
    "pickup_before_dropoff": trip(tpep_dropoff_datetime=datetime(2024, 3, 1, 7, 0)),
    "duration_under_5h": trip(tpep_dropoff_datetime=datetime(2024, 3, 1, 14, 0)),
    "known_zones": trip(PULocationID=999),
    "passengers_1_to_6": trip(passenger_count=9),
    "plausible_date": trip(tpep_pickup_datetime=datetime(2009, 1, 1, 8, 0),
                           tpep_dropoff_datetime=datetime(2009, 1, 1, 8, 20)),
}
rows = [trip(), trip(passenger_count=None)] + list(BROKEN.values())
df = normalize_trips(spark.createDataFrame(rows))

# normalize_trips
check("renames to snake_case", {"vendor_id", "pickup_ts", "pu_zone_id", "do_zone_id"} <= set(df.columns))
check("derives duration_min", df.first()["duration_min"] == 20.0)
check("derives pickup_hour", df.first()["pickup_hour"] == datetime(2024, 3, 1, 8, 0))
check("trip_key is deterministic", normalize_trips(spark.createDataFrame([trip()])).first()["trip_key"]
      == df.first()["trip_key"])

# split_valid
valid, rejected = split_valid(df)
check("valid rows kept (incl. unknown passenger count)", valid.count() == 2)
failed = {r["failed_rules"][0] for r in rejected.select("failed_rules").collect()}
check("each broken rule quarantined by name", failed == set(BROKEN))
check("every quality rule is covered by a test case", set(QUALITY_RULES) == set(BROKEN))
check("one failed rule per broken row", rejected.filter(F.size("failed_rules") != 1).count() == 0)

# pseudonymize
ids = spark.createDataFrame([(42,), (42,), (7,)], ["driver_id"]).select(pseudonymize("driver_id").alias("k"))
keys = [r["k"] for r in ids.collect()]
check("pseudonym is deterministic (joinable)", keys[0] == keys[1])
check("pseudonym differs per driver", keys[0] != keys[2])
check("pseudonym hides the id", "42" not in keys[0] and len(keys[0]) == 64)
os.environ["PII_SALT"] = "another-salt"  # read when the column is built, so rebuild it
resalted = spark.createDataFrame([(42,)], ["driver_id"]).select(pseudonymize("driver_id").alias("k"))
check("pseudonym depends on the salt", resalted.first()["k"] != keys[0])

print(f"\n{len(FAILURES)} failed" if FAILURES else "\nall unit tests passed")
sys.exit(1 if FAILURES else 0)
