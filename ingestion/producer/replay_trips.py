"""Replay one month of real TLC trips into Kafka as a live stream.

Pickup times are shifted so the first trip happens "now", then trips are emitted
following their real rhythm, accelerated by REPLAY_SPEED (60 = one hour per minute).
Each trip gets a random driver_id so the stream can be joined with the fleet (CDC).
"""
import glob
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pyarrow.compute as pc
import pyarrow.parquet as pq
from confluent_kafka import Producer

TOPIC = os.getenv("TOPIC", "trips_live")
SPEED = float(os.getenv("REPLAY_SPEED", "60"))
N_DRIVERS = int(os.getenv("N_DRIVERS", "10000"))
FILES = sorted(glob.glob("/data/raw/replay/*.parquet"))


def load_sorted_trips():
    """Keep only trips inside the file's month (raw files contain outlier dates)."""
    year, month = map(int, FILES[0].rsplit("_", 1)[1][:7].split("-"))
    start = datetime(year, month, 1)
    end = datetime(year + month // 12, month % 12 + 1, 1)
    table = pq.read_table(FILES[0])
    pickup = table["tpep_pickup_datetime"]
    table = table.filter(pc.and_(pc.greater_equal(pickup, start), pc.less(pickup, end)))
    return table.sort_by("tpep_pickup_datetime")


def to_event(row: dict, event_time: datetime) -> bytes:
    row = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in row.items()}
    row["trip_id"] = str(uuid.uuid4())
    row["driver_id"] = random.randint(1, N_DRIVERS)
    row["event_time"] = event_time.isoformat()
    return json.dumps(row).encode()


def main() -> None:
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA", "kafka:9092"), "linger.ms": 50})
    table = load_sorted_trips()
    print(f"Replaying {table.num_rows:,} trips from {FILES[0]} at x{SPEED}", flush=True)

    first = table["tpep_pickup_datetime"][0].as_py()
    start_wall = datetime.now(timezone.utc)
    sent = 0
    for batch in table.to_batches(max_chunksize=5000):
        for row in batch.to_pylist():
            elapsed = (row["tpep_pickup_datetime"] - first).total_seconds() / SPEED
            wait = elapsed - (datetime.now(timezone.utc) - start_wall).total_seconds()
            if wait > 0:
                time.sleep(wait)
            event_time = datetime.now(timezone.utc)
            producer.produce(TOPIC, key=str(row["PULocationID"]), value=to_event(row, event_time))
            sent += 1
            if sent % 1000 == 0:
                producer.poll(0)
                print(f"sent {sent:,} (trip time {row['tpep_pickup_datetime']})", flush=True)
    producer.flush()


if __name__ == "__main__":
    main()
