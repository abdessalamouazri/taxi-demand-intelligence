"""SparkSession factory. Delta/S3A settings live in docker/spark/spark-defaults.conf."""
import os

from pyspark.sql import SparkSession


def get_spark(app: str, cores: int = 2) -> SparkSession:
    """cores caps what this app takes on the shared worker so several apps can run."""
    return (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
        .config("spark.cores.max", cores)
        .getOrCreate()
    )
