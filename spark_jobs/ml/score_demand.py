"""Batch scoring: forecast next-hour demand for every zone with the latest registered model."""
import shutil
import uuid

import mlflow
from pyspark.ml import PipelineModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from common.config import PG_PROPS, PG_URL, path
from common.spark import get_spark

spark = get_spark("ml-score-demand")
# Download into the shared /data mount: executors must read the model files too.
local_dir = f"/data/mlflow_tmp/{uuid.uuid4()}"
mlflow.artifacts.download_artifacts("models:/taxi-demand/latest", dst_path=local_dir)
model = PipelineModel.load(f"file://{local_dir}/sparkml")

features = spark.read.format("delta").load(path("gold", "demand_features"))
latest = (features.withColumn("rn", F.row_number().over(
              Window.partitionBy("pu_zone_id").orderBy(F.desc("pickup_hour"))))
          .filter("rn = 1").drop("rn").fillna(0))

forecast = (model.transform(latest)
            .select("pu_zone_id",
                    (F.col("pickup_hour") + F.expr("INTERVAL 1 HOUR")).alias("forecast_hour"),
                    F.greatest(F.round("prediction", 1), F.lit(0.0)).alias("predicted_trips"),
                    F.current_timestamp().alias("scored_at")))

forecast.write.format("delta").mode("overwrite").save(path("gold", "demand_forecast"))
forecast.write.jdbc(PG_URL, "demand_forecast", mode="overwrite", properties=PG_PROPS)
print("gold.demand_forecast zones:", forecast.count())
shutil.rmtree(local_dir, ignore_errors=True)
