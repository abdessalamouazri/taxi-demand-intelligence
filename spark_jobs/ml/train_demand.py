"""Train demand models (H+1 pickups per zone), compare them in MLflow, register the best.

Time-based split: the last 14 days are the test set (no future leakage).
"""
from datetime import datetime, timedelta

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from common.config import PG_PROPS, PG_URL, path
from common.serving import upsert
from common.spark import get_spark

FEATURES = ["pu_zone_id", "hour_of_day", "day_of_week", "is_weekend", "is_holiday",
            "trips", "lag_1h", "lag_24h", "lag_168h", "avg_3h", "avg_24h"]
LABEL = "label_next_hour"
MODEL_NAME = "taxi-demand"
# Shared bind mount (/data) so the driver and executors see the same model files.
DFS_TMP = "/data/mlflow_tmp"

spark = get_spark("ml-train-demand", cores=2)
data = spark.read.format("delta").load(path("gold", "demand_features")).dropna(subset=FEATURES + [LABEL])
cutoff = data.agg(F.max("pickup_hour")).first()[0] - timedelta(days=14)
train, test = data.filter(F.col("pickup_hour") < cutoff).cache(), data.filter(F.col("pickup_hour") >= cutoff).cache()

CANDIDATES = {
    "linear_regression": LinearRegression(featuresCol="features", labelCol=LABEL),
    "random_forest": RandomForestRegressor(featuresCol="features", labelCol=LABEL, numTrees=50,
                                           maxDepth=10, maxBins=300),
    "gbt": GBTRegressor(featuresCol="features", labelCol=LABEL, maxIter=60, maxDepth=6, maxBins=300),
}

mlflow.set_experiment("taxi-demand")
best = None
for name, estimator in CANDIDATES.items():
    with mlflow.start_run(run_name=name) as run:
        model = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"), estimator]).fit(train)
        preds = model.transform(test)
        metrics = {m: RegressionEvaluator(labelCol=LABEL, metricName=m).evaluate(preds)
                   for m in ["rmse", "mae", "r2"]}
        mlflow.log_params({"model": name, "train_rows": train.count(), "test_from": str(cutoff),
                           **{k: str(v) for k, v in estimator.extractParamMap().items() if k.name in
                              ("numTrees", "maxDepth", "maxIter")}})
        mlflow.log_metrics(metrics)
        # MLflow first tries a direct Spark write and logs a harmless "mlflow-artifacts" error,
        # then falls back to DFS_TMP.
        mlflow.spark.log_model(model, "model", dfs_tmpdir=DFS_TMP)
        print(f"{name:18s} rmse={metrics['rmse']:.2f} mae={metrics['mae']:.2f} r2={metrics['r2']:.3f}")
        if best is None or metrics["rmse"] < best[1]["rmse"]:
            best = (run.info.run_id, metrics, name, preds)

run_id, metrics, name, preds = best
version = mlflow.register_model(f"runs:/{run_id}/model", MODEL_NAME).version
print(f"Registered {MODEL_NAME} v{version} <- {name} (rmse={metrics['rmse']:.2f})")

# One row per training run: Grafana plots MAE across runs to spot model drift.
upsert("model_runs", [(datetime.now(), int(version), name, metrics["rmse"], metrics["mae"], metrics["r2"], str(cutoff))],
       ["trained_at", "version", "algorithm", "rmse", "mae", "r2", "test_from"], key=["version"])

# Backtest table for the business dashboard: predicted vs actual on the test period.
(preds.select("pu_zone_id", "pickup_hour", F.col(LABEL).alias("actual"),
              F.round("prediction", 1).alias("predicted"))
 .write.jdbc(PG_URL, "demand_backtest", mode="overwrite", properties=PG_PROPS))
