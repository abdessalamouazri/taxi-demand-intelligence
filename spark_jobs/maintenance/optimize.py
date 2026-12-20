"""Compact the small files written every 30 s by the streaming jobs (Delta OPTIMIZE).

Fewer files = faster reads, faster VACUUM (GDPR erasure) and cheaper S3 listings.
Old files are kept 7 days (default retention) so streams and time travel keep working.
"""
from delta.tables import DeltaTable

from common.config import path
from common.delta_retry import with_retry
from common.spark import get_spark

spark = get_spark("maintenance-optimize", cores=1)

for layer, table in [("bronze", "trips_live"), ("bronze", "drivers_cdc"),
                     ("silver", "trips_live"), ("gold", "zone_hourly_speed")]:
    location = path(layer, table)
    if DeltaTable.isDeltaTable(spark, location):
        delta = DeltaTable.forPath(spark, location)
        metrics = with_retry(lambda: delta.optimize().executeCompaction()).first()["metrics"]
        print(f"{layer}.{table}: {metrics['numFilesRemoved']} files -> {metrics['numFilesAdded']}")
        delta.vacuum()  # default 7-day retention, safe while streams run
