"""Gold demand_features: one row per (zone, hour) with lag features and the H+1 label."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.config import HOLIDAYS, path
from common.spark import get_spark

spark = get_spark("gold-features")

hourly = spark.read.format("delta").load(path("gold", "zone_hourly")).select("pu_zone_id", "pickup_hour", "trips")

# Dense grid: hours without trips must exist with trips = 0, otherwise lags are wrong.
bounds = hourly.agg(F.min("pickup_hour").alias("lo"), F.max("pickup_hour").alias("hi"))
hours = bounds.select(F.explode(F.sequence("lo", "hi", F.expr("INTERVAL 1 HOUR"))).alias("pickup_hour"))
zones = hourly.select("pu_zone_id").distinct()
grid = (zones.crossJoin(hours)
        .join(hourly, ["pu_zone_id", "pickup_hour"], "left")
        .fillna({"trips": 0}))

w = Window.partitionBy("pu_zone_id").orderBy("pickup_hour")
features = (grid
            .withColumn("hour_of_day", F.hour("pickup_hour"))
            .withColumn("day_of_week", F.dayofweek("pickup_hour"))
            .withColumn("is_weekend", F.col("day_of_week").isin(1, 7).cast("int"))
            .withColumn("is_holiday", F.to_date("pickup_hour").cast("string").isin(HOLIDAYS).cast("int"))
            .withColumn("lag_1h", F.lag("trips", 1).over(w))
            .withColumn("lag_24h", F.lag("trips", 24).over(w))
            .withColumn("lag_168h", F.lag("trips", 168).over(w))
            .withColumn("avg_3h", F.avg("trips").over(w.rowsBetween(-2, 0)))
            .withColumn("avg_24h", F.avg("trips").over(w.rowsBetween(-23, 0)))
            .withColumn("label_next_hour", F.lead("trips", 1).over(w)))

features.write.format("delta").mode("overwrite").save(path("gold", "demand_features"))
print("gold.demand_features rows:", spark.read.format("delta").load(path("gold", "demand_features")).count())
