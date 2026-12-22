"""Speed path -> Bronze: Kafka topics stored raw (JSON string + Kafka metadata).

Two continuous queries in one app:
  trips_live          -> bronze/trips_live
  cdc.public.drivers  -> bronze/drivers_cdc   (Debezium envelope, contains PII)
"""
from pyspark.sql import functions as F

from common.config import KAFKA, TOPIC_DRIVERS, TOPIC_TRIPS, checkpoint, path
from common.progress import monitor
from common.spark import get_spark

spark = get_spark("bronze-stream", cores=1)
monitor(spark)


def raw_stream(topic: str, table: str):
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", KAFKA)
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .load()
          .select(F.col("key").cast("string"), F.col("value").cast("string"),
                  "topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"))
          .withColumn("_source", F.concat(F.lit("kafka:"), F.col("topic")))
          .withColumn("_ingest_ts", F.current_timestamp()))
    return (df.writeStream.format("delta").queryName(f"bronze_{table}")
            .option("checkpointLocation", checkpoint(f"bronze_{table}"))
            .trigger(processingTime="30 seconds")
            .start(path("bronze", table)))


if __name__ == "__main__":
    raw_stream(TOPIC_TRIPS, "trips_live")
    raw_stream(TOPIC_DRIVERS, "drivers_cdc")
    spark.streams.awaitAnyTermination()
