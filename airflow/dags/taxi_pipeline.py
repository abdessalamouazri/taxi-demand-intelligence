"""Daily batch pipeline: Bronze -> Silver (GX gate) -> Gold -> ML train -> scoring -> smoke test.

Each task submits one Spark job from spark_jobs/ to the standalone cluster.
The streaming apps (stream-bronze, stream-speed) run continuously outside Airflow.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SUBMIT = "cd /opt/jobs && /opt/spark/bin/spark-submit --conf spark.driver.host=airflow {}"


def spark_task(task_id: str, job: str) -> BashOperator:
    # pool "spark" has 1 slot: batch jobs run one at a time so the streams keep their cores
    return BashOperator(task_id=task_id, bash_command=SUBMIT.format(job), pool="spark")


with DAG(
    dag_id="taxi_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["lambda", "batch"],
) as dag:
    bronze = spark_task("bronze_batch_ingest", "bronze/batch_ingest.py")
    silver_trips = spark_task("silver_trips_with_gx", "silver/trips_batch.py")
    silver_drivers = spark_task("silver_drivers_cdc", "silver/drivers.py")
    zone_hourly = spark_task("gold_zone_hourly_reconcile", "gold/zone_hourly.py")
    star = spark_task("gold_star_schema", "gold/star.py")
    cube = spark_task("gold_cube", "gold/cube.py")
    features = spark_task("gold_demand_features", "gold/features.py")
    train = spark_task("ml_train_and_register", "ml/train_demand.py")
    score = spark_task("ml_score_next_hour", "ml/score_demand.py")
    purge = spark_task("maintenance_purge_bronze", "maintenance/purge_bronze.py")
    optimize = spark_task("maintenance_optimize", "maintenance/optimize.py")
    smoke = spark_task("smoke_test", "/opt/tests/smoke_test.py")

    bronze >> silver_trips >> [zone_hourly, star]
    star >> cube
    zone_hourly >> features >> train >> score
    silver_drivers >> purge >> optimize  # VACUUM in optimize removes purged files
    [score, cube, optimize] >> smoke  # end-to-end checks on the fresh data
