"""GDPR right to erasure (art. 17) for one driver, across every layer.

    spark-submit gdpr/erase_driver.py <driver_id>

1. Source: delete the driver in Postgres (Debezium propagates a delete event).
2. Bronze: delete raw CDC events and live trips that carry the driver_id.
3. Silver: delete the pseudonymized driver; unlink their trips (driver_key -> NULL).
4. VACUUM RETAIN 1 HOURS. Never 0: with streams writing, VACUUM 0 deletes files of
   in-flight commits and corrupts the table. Files rewritten by this DELETE are removed
   physically by the daily maintenance VACUUM (24 h retention on PII tables).
5. Record the erasure (hash only, never the id) in gdpr/erasure_log.
Kafka copies expire with the topic retention (7 days, see docker/kafka.yml).
"""
import os
import sys
import time

import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common.config import PG_PROPS, path
from common.delta_retry import with_retry
from common.spark import get_spark

driver_id = int(sys.argv[1])
spark = get_spark("gdpr-erase", cores=1)
# Same salted hash as common.transforms.pseudonymize, used to find Silver rows.
key = spark.range(1).select(F.sha2(F.lit(os.getenv("PII_SALT", "") + str(driver_id)), 256)).first()[0]

with psycopg2.connect(host="postgres", dbname="fleet", user=PG_PROPS["user"],
                      password=PG_PROPS["password"]) as conn, conn.cursor() as cur:
    cur.execute("DELETE FROM drivers WHERE driver_id = %s", (driver_id,))
    print(f"source: {cur.rowcount} row deleted")

# The Debezium delete event still carries the personal data (before image):
# wait until it reaches Bronze so it is purged together with the rest.
CDC_MATCH = (f"get_json_object(value, '$.after.driver_id') = {driver_id} OR "
             f"get_json_object(value, '$.before.driver_id') = {driver_id}")
for _ in range(24):
    events = spark.read.format("delta").load(path("bronze", "drivers_cdc")).filter(CDC_MATCH)
    if events.filter("get_json_object(value, '$.op') = 'd'").count() > 0:
        break
    time.sleep(5)


ACTIONS = [
    ("bronze", "drivers_cdc", lambda t: t.delete(CDC_MATCH)),
    ("bronze", "trips_live", lambda t: t.delete(f"get_json_object(value, '$.driver_id') = {driver_id}")),
    ("silver", "drivers", lambda t: t.delete(F.col("driver_key") == key)),
    ("silver", "trips_live", lambda t: t.update(F.col("driver_key") == key, {"driver_key": F.lit(None)})),
]
for layer, table, action in ACTIONS:
    location = path(layer, table)
    if DeltaTable.isDeltaTable(spark, location):
        delta = DeltaTable.forPath(spark, location)
        # Compact first: a fast DELETE fits between two streaming commits (30 s).
        delta.optimize().executeCompaction()
        with_retry(lambda: action(delta), attempts=10)
        delta.vacuum(1)
        print(f"{layer}.{table}: erased (physical purge by next maintenance VACUUM)")

(spark.createDataFrame([(key,)], ["driver_key"])
 .withColumn("erased_at", F.current_timestamp())
 .write.format("delta").mode("append").save(path("gdpr", "erasure_log")))
print("erasure logged for driver_key", key[:12], "...")
