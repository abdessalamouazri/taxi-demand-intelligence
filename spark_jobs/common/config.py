"""Central place for paths, endpoints and credentials (credentials come from env)."""
import os

LAKE = "s3a://lake"
CHECKPOINTS = f"{LAKE}/_checkpoints"
RAW = "/data/raw"
KAFKA = os.getenv("KAFKA", "kafka:9092")
TOPIC_TRIPS = "trips_live"
TOPIC_DRIVERS = "cdc.public.drivers"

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
