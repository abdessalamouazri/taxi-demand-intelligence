"""Gold analytics cube with Spark SQL: GROUP BY CUBE over time, borough and payment."""
from common.config import PG_PROPS, PG_URL, path
from common.spark import get_spark

spark = get_spark("gold-cube")

spark.read.format("delta").load(path("silver", "trips")).createOrReplaceTempView("trips")
spark.read.format("delta").load(path("bronze", "zones")).createOrReplaceTempView("zones")

# Zone dimension (also used by dashboards to label zones).
dim_zone = spark.sql("""
    SELECT CAST(LocationID AS INT) AS zone_id, Borough AS borough, Zone AS zone, service_zone
    FROM zones""")
dim_zone.write.format("delta").mode("overwrite").save(path("gold", "dim_zone"))
dim_zone.write.jdbc(PG_URL, "dim_zone", mode="overwrite", properties=PG_PROPS)
dim_zone.createOrReplaceTempView("dim_zone")

cube = spark.sql("""
    SELECT date_trunc('month', t.pickup_ts)           AS month,
           hour(t.pickup_ts)                          AS hour_of_day,
           z.borough,
           CASE t.payment_type WHEN 1 THEN 'card' WHEN 2 THEN 'cash' WHEN 3 THEN 'no charge'
                               WHEN 4 THEN 'dispute' ELSE 'other' END AS payment,
           COUNT(*)                                   AS trips,
           ROUND(SUM(t.total_amount), 2)              AS revenue,
           ROUND(AVG(t.tip_amount), 2)                AS avg_tip,
           ROUND(AVG(t.trip_distance), 2)             AS avg_distance,
           ROUND(AVG(t.duration_min), 1)              AS avg_duration,
           GROUPING_ID()                              AS grouping_level
    FROM trips t JOIN dim_zone z ON t.pu_zone_id = z.zone_id
    GROUP BY CUBE (month, hour_of_day, z.borough, payment)
""")
cube.write.format("delta").mode("overwrite").save(path("gold", "trips_cube"))
cube = spark.read.format("delta").load(path("gold", "trips_cube"))
cube.write.jdbc(PG_URL, "trips_cube", mode="overwrite", properties=PG_PROPS)
print("gold.trips_cube rows:", cube.count())
