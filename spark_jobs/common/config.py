"""Central place for paths, endpoints and credentials (credentials come from env)."""
import os

LAKE = "s3a://lake"
CHECKPOINTS = f"{LAKE}/_checkpoints"
RAW = "/data/raw"
KAFKA = os.getenv("KAFKA", "kafka:9092")
TOPIC_TRIPS = "trips_live"
TOPIC_DRIVERS = "cdc.public.drivers"

# 2024 US federal holidays covered by the data (dim_time and ML features).
HOLIDAYS = ["2024-01-01", "2024-01-15", "2024-02-19", "2024-05-27", "2024-06-19",
            "2024-07-04", "2024-09-02", "2024-10-14", "2024-11-11", "2024-11-28", "2024-12-25"]

PG_URL = "jdbc:postgresql://postgres:5432/serving"
PG_PROPS = {
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin"),
    "driver": "org.postgresql.Driver",
}


def path(layer: str, table: str) -> str:
    """Delta table location, e.g. path('silver', 'trips') -> s3a://lake/silver/trips."""
    return f"{LAKE}/{layer}/{table}"


def checkpoint(name: str) -> str:
    return f"{CHECKPOINTS}/{name}"
