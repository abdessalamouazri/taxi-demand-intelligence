"""Speed layer app: runs the live Silver and live KPI queries together."""
import time

from delta.tables import DeltaTable

from common.config import path
from common.progress import monitor
from common.spark import get_spark
from speed import live_kpis, live_silver

spark = get_spark("speed-layer", cores=1)
monitor(spark)
live_silver.start(spark)

# live_kpis reads silver/trips_live, created by the first micro-batch above.
while not DeltaTable.isDeltaTable(spark, path("silver", "trips_live")):
    time.sleep(5)
live_kpis.start(spark)

spark.streams.awaitAnyTermination()
