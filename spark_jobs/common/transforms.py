"""Business logic shared by the batch and speed paths (one code base, no duplication)."""
import os
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

RENAMES = {
    "VendorID": "vendor_id", "tpep_pickup_datetime": "pickup_ts",
    "tpep_dropoff_datetime": "dropoff_ts", "PULocationID": "pu_zone_id",
    "DOLocationID": "do_zone_id", "RatecodeID": "ratecode_id", "Airport_fee": "airport_fee",
}
TYPES = {
    "vendor_id": "int", "pickup_ts": "timestamp", "dropoff_ts": "timestamp",
    "passenger_count": "int", "trip_distance": "double", "ratecode_id": "int",
    "pu_zone_id": "int", "do_zone_id": "int", "payment_type": "int",
    "fare_amount": "double", "tip_amount": "double", "total_amount": "double",
}
# Row-level rules. Rows failing any rule go to quarantine instead of Silver.
QUALITY_RULES = {
    "fare_non_negative": "fare_amount >= 0 AND total_amount >= 0",
    "positive_distance": "trip_distance > 0 AND trip_distance < 200",
    "pickup_before_dropoff": "pickup_ts < dropoff_ts",
    "duration_under_5h": "duration_min <= 300",
    "known_zones": "pu_zone_id BETWEEN 1 AND 263 AND do_zone_id BETWEEN 1 AND 263",
    "passengers_1_to_6": "passenger_count IS NULL OR passenger_count BETWEEN 1 AND 6",  # null = unknown, still a trip
    "plausible_date": "pickup_ts >= '2015-01-01' AND pickup_ts <= current_timestamp()",
}


def normalize_trips(df: DataFrame) -> DataFrame:
    """Rename to snake_case, cast types, add derived columns and a deterministic key."""
    for old, new in RENAMES.items():
        df = df.withColumnRenamed(old, new)
    df = df.select([F.col(c).cast(TYPES[c]) if c in TYPES else F.col(c) for c in df.columns])
    key_cols = ["vendor_id", "pickup_ts", "dropoff_ts", "pu_zone_id", "do_zone_id", "total_amount"]
    return (df
            .withColumn("duration_min", (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60)
            .withColumn("pickup_hour", F.date_trunc("hour", "pickup_ts"))
            .withColumn("pickup_date", F.to_date("pickup_ts"))
            .withColumn("trip_key", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in key_cols]), 256)))


def split_valid(df: DataFrame, rules: dict = QUALITY_RULES) -> tuple[DataFrame, DataFrame]:
    """Return (valid rows, rejected rows with the list of failed rules)."""
    checks = {name: F.coalesce(F.expr(expr), F.lit(False)) for name, expr in rules.items()}
    failed = F.array_compact(F.array(*[F.when(~ok, F.lit(name)) for name, ok in checks.items()]))
    all_ok = reduce(lambda a, b: a & b, checks.values())
    return df.filter(all_ok), df.filter(~all_ok).withColumn("failed_rules", failed)


def pseudonymize(col: str) -> Column:
    """GDPR: salted SHA-256 so identifiers can be joined but not reversed."""
    return F.sha2(F.concat(F.lit(os.getenv("PII_SALT", "")), F.col(col).cast("string")), 256)
