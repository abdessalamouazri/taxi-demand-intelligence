"""Gold OLAP aggregates with Spark SQL over the star schema (CUBE, ROLLUP, GROUPING SETS)."""
from common.config import PG_PROPS, PG_URL, path
from common.spark import get_spark

spark = get_spark("gold-cube")
for table in ["fact_trips", "dim_time", "dim_zone", "dim_vendor", "dim_payment"]:
    spark.read.format("delta").load(path("gold", table)).createOrReplaceTempView(table)

# Shared star join; averages are re-derived from additive sums so every level stays exact.
STAR = """
    FROM fact_trips f
    JOIN dim_time t      ON t.pickup_hour = f.pickup_hour
    JOIN dim_zone pu     ON pu.zone_id = f.pu_zone_id
    LEFT JOIN dim_zone dz  ON dz.zone_id = f.do_zone_id
    LEFT JOIN dim_payment p ON p.payment_type = f.payment_type
    LEFT JOIN dim_vendor v  ON v.vendor_id = f.vendor_id"""
MEASURES = """
    SUM(f.trips) AS trips, ROUND(SUM(f.revenue), 2) AS revenue,
    ROUND(SUM(f.tips) / SUM(f.trips), 2) AS avg_tip,
    ROUND(SUM(f.distance_miles) / SUM(f.trips), 2) AS avg_distance,
    ROUND(SUM(f.duration_min) / SUM(f.trips), 1) AS avg_duration,
    GROUPING_ID() AS grouping_level"""

AGGREGATES = {
    # Main cube: every combination of month, hour, borough and payment (dashboards use it).
    "trips_cube": f"""SELECT t.month, t.hour AS hour_of_day, pu.borough, COALESCE(p.payment, 'other') AS payment,
        {MEASURES} {STAR} GROUP BY CUBE (t.month, t.hour, pu.borough, COALESCE(p.payment, 'other'))""",
    # Geographic hierarchy: borough -> zone, with subtotals per borough and a grand total.
    "trips_geo_rollup": f"""SELECT pu.borough, pu.zone,
        ROUND(100 * SUM(f.tips) / SUM(f.fares), 1) AS tip_pct_of_fare,
        {MEASURES} {STAR} GROUP BY ROLLUP (pu.borough, pu.zone)""",
    # Calendar cube: weekday x holiday x vendor (operator).
    "trips_calendar_cube": f"""SELECT t.day_of_week, t.day_name, t.is_holiday, COALESCE(v.vendor, 'unknown') AS vendor,
        {MEASURES} {STAR} GROUP BY CUBE ((t.day_of_week, t.day_name), t.is_holiday, COALESCE(v.vendor, 'unknown'))""",
    # Origin-destination flows between boroughs, plus totals per origin and overall.
    "borough_flows": f"""SELECT pu.borough AS from_borough, dz.borough AS to_borough,
        {MEASURES} {STAR} GROUP BY GROUPING SETS ((pu.borough, dz.borough), (pu.borough), ())""",
}

for table, sql in AGGREGATES.items():
    spark.sql(sql).write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .save(path("gold", table))
    result = spark.read.format("delta").load(path("gold", table))
    result.write.jdbc(PG_URL, table, mode="overwrite", properties=PG_PROPS)
    print(f"gold.{table} rows: {result.count()}")
