"""Replay one month of real TLC trips into Kafka as a live stream.

Pickup times are shifted so the first trip happens "now", then trips are emitted
following their real rhythm, accelerated by REPLAY_SPEED (60 = one hour per minute).
Each trip gets a random *active* driver from the fleet DB (refreshed every minute), so
erased or suspended drivers stop receiving trips.
"""
import glob
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import pyarrow.compute as pc
import psycopg2
import pyarrow.parquet as pq
from confluent_kafka import Consumer, Producer, TopicPartition

TOPIC = os.getenv("TOPIC", "trips_live")
SPEED = float(os.getenv("REPLAY_SPEED", "60"))
# Newest month wins: dropping the next month in data/raw/replay moves the live stream forward.
REPLAY_FILE = sorted(glob.glob("/data/raw/replay/*.parquet"))[-1]


def last_replayed_pickup() -> datetime | None:
    """Read the last message of each partition so a restart resumes instead of replaying."""
    consumer = Consumer({"bootstrap.servers": os.getenv("KAFKA", "kafka:9092"), "group.id": "replay-resume"})
    meta = consumer.list_topics(TOPIC, timeout=10).topics.get(TOPIC)
    latest = None
    for p in (meta.partitions if meta and not meta.error else {}):
        low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)
        if high > low:
            consumer.assign([TopicPartition(TOPIC, p, high - 1)])
            msg = consumer.poll(10)
            if msg and not msg.error():
                pickup = datetime.fromisoformat(json.loads(msg.value())["tpep_pickup_datetime"])
                latest = max(latest, pickup) if latest else pickup
    consumer.close()
    return latest


def load_sorted_trips():
    """Keep only trips inside the file's month (raw files contain outlier dates)."""
    year, month = map(int, REPLAY_FILE.rsplit("_", 1)[1][:7].split("-"))
    start = datetime(year, month, 1)
    end = datetime(year + month // 12, month % 12 + 1, 1)
    # REPLAY_FROM overrides Kafka (e.g. after Kafka lost its log): resume after that pickup.
    override = os.getenv("REPLAY_FROM")
    resume = datetime.fromisoformat(override) if override else last_replayed_pickup()
    if resume:
        print(f"Resuming after {resume}", flush=True)
        start = max(start, resume + timedelta(seconds=1))
    table = pq.read_table(REPLAY_FILE)
    pickup = table["tpep_pickup_datetime"]
    table = table.filter(pc.and_(pc.greater_equal(pickup, start), pc.less(pickup, end)))
    return table.sort_by("tpep_pickup_datetime")


_drivers = {"ids": [], "loaded_at": 0.0}


def active_driver() -> int:
    if time.time() - _drivers["loaded_at"] > 60 or not _drivers["ids"]:
        with psycopg2.connect(host="postgres", dbname="fleet", user=os.environ["POSTGRES_USER"],
                              password=os.environ["POSTGRES_PASSWORD"]) as conn, conn.cursor() as cur:
            cur.execute("SELECT driver_id FROM drivers WHERE status = 'active'")
            _drivers["ids"] = [r[0] for r in cur.fetchall()] or [0]
        _drivers["loaded_at"] = time.time()
    return random.choice(_drivers["ids"])


def to_event(row: dict, event_time: datetime) -> bytes:
    row = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in row.items()}
    row["trip_id"] = str(uuid.uuid4())
    row["driver_id"] = active_driver()
    row["event_time"] = event_time.isoformat()
    return json.dumps(row).encode()


def main() -> None:
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA", "kafka:9092"), "linger.ms": 50})
    table = load_sorted_trips()
    print(f"Replaying {table.num_rows:,} trips from {REPLAY_FILE} at x{SPEED}", flush=True)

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
