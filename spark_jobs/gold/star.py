"""Gold star schema: fact_trips + dim_time, dim_zone, dim_vendor, dim_payment (cahier 4.1).

fact_trips grain: pickup hour x pickup zone x dropoff zone x payment x vendor (additive measures
only, so every OLAP query in gold/cube.py can re-aggregate it).
"""
from pyspark.sql import functions as F

from common.config import HOLIDAYS, PG_PROPS, PG_URL, path
from common.spark import get_spark

spark = get_spark("gold-star")


def save(df, table: str, serving: bool = True) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(path("gold", table))
    if serving:  # small dimensions also go to Postgres for the dashboards
        spark.read.format("delta").load(path("gold", table)) \
            .write.jdbc(PG_URL, table, mode="overwrite", properties=PG_PROPS)


zones = spark.read.format("delta").load(path("bronze", "zones"))
save(zones.select(F.col("LocationID").cast("int").alias("zone_id"), F.col("Borough").alias("borough"),
                  F.col("Zone").alias("zone"), "service_zone"), "dim_zone")

# TLC data dictionary codes.
save(spark.createDataFrame([(1, "Creative Mobile Technologies"), (2, "Curb Mobility"),
                            (6, "Myle Technologies"), (7, "Helix")], "vendor_id INT, vendor STRING"),
     "dim_vendor")
save(spark.createDataFrame([(0, "flex fare"), (1, "card"), (2, "cash"), (3, "no charge"),
                            (4, "dispute"), (5, "unknown"), (6, "voided")], "payment_type INT, payment STRING"),
     "dim_payment")

trips = spark.read.format("delta").load(path("silver", "trips"))
fact = (trips.groupBy("pickup_hour", "pu_zone_id", "do_zone_id",
                      F.coalesce("payment_type", F.lit(5)).alias("payment_type"), "vendor_id")
        .agg(F.count("*").alias("trips"),
             F.round(F.sum("total_amount"), 2).alias("revenue"),
             F.round(F.sum("fare_amount"), 2).alias("fares"),
             F.round(F.sum("tip_amount"), 2).alias("tips"),
             F.round(F.sum("trip_distance"), 2).alias("distance_miles"),
             F.round(F.sum("duration_min"), 1).alias("duration_min"))
        .withColumn("pickup_date", F.to_date("pickup_hour")))
fact.repartition("pickup_date").write.format("delta").mode("overwrite") \
    .option("overwriteSchema", True).partitionBy("pickup_date").save(path("gold", "fact_trips"))

fact = spark.read.format("delta").load(path("gold", "fact_trips"))
dim_time = (fact.select("pickup_hour").distinct()
            .withColumn("date", F.to_date("pickup_hour"))
            .withColumn("hour", F.hour("pickup_hour"))
            .withColumn("day_of_week", (F.dayofweek("pickup_hour") + 5) % 7 + 1)  # ISO: 1 = Monday
            .withColumn("day_name", F.date_format("pickup_hour", "EEE"))
            .withColumn("week", F.weekofyear("pickup_hour"))
            .withColumn("month", F.date_trunc("month", "pickup_hour"))
            .withColumn("is_weekend", F.col("day_of_week") >= 6)
            .withColumn("is_holiday", F.col("date").cast("string").isin(HOLIDAYS)))
save(dim_time, "dim_time")
print("gold.fact_trips rows:", fact.count(), "| dim_time rows:", dim_time.count())
