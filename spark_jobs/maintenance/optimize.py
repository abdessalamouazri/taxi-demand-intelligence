"""Compact the small files written every 30 s by the streaming jobs (Delta OPTIMIZE).

Fewer files = faster reads, faster VACUUM (GDPR erasure) and cheaper S3 listings.
VACUUM keeps 24 h of old files on PII tables (completes GDPR erasures within a day)
and 7 days elsewhere. Both are far longer than any in-flight streaming commit.
"""
from delta.tables import DeltaTable

from common.config import path
from common.delta_retry import with_retry
from common.spark import get_spark

spark = get_spark("maintenance-optimize", cores=1)

TABLES = {  # (layer, table): VACUUM retention in hours
    ("bronze", "trips_live"): 24, ("bronze", "drivers_cdc"): 24,
    ("silver", "trips_live"): 24, ("silver", "drivers"): 24,
    ("gold", "zone_hourly_speed"): 168,
}

for (layer, table), retention in TABLES.items():
    location = path(layer, table)
    if DeltaTable.isDeltaTable(spark, location):
        delta = DeltaTable.forPath(spark, location)
        metrics = with_retry(lambda: delta.optimize().executeCompaction()).first()["metrics"]
        print(f"{layer}.{table}: {metrics['numFilesRemoved']} files -> {metrics['numFilesAdded']}")
        delta.vacuum(retention)
