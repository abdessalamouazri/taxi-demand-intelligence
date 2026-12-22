"""Streaming monitor: every micro-batch's progress goes to serving.stream_progress (read by Grafana).

Spark does not commit offsets to a Kafka consumer group, so kafka-exporter cannot see its lag.
The Kafka source reports it itself (offsets behind the latest offset), so we record that.
"""
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

from common.serving import upsert

COLUMNS = ["ts", "query", "offsets_behind", "input_rows_per_s", "processed_rows_per_s",
           "batch_rows", "batch_ms"]


class ProgressToPostgres(StreamingQueryListener):
    def onQueryStarted(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        p = event.progress
        behind = [float(s.metrics.get("avgOffsetsBehindLatest", 0)) for s in p.sources if s.metrics]
        try:
            upsert("stream_progress", [(
                datetime.fromisoformat(p.timestamp.rstrip("Z")), p.name or str(p.id),
                sum(behind) if behind else None, p.inputRowsPerSecond, p.processedRowsPerSecond,
                p.numInputRows, p.batchDuration)], COLUMNS, key=["ts", "query"])
        except Exception as e:  # monitoring must never stop the stream
            print(f"stream_progress write failed: {e}", flush=True)

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        pass


def monitor(spark: SparkSession) -> None:
    spark.streams.addListener(ProgressToPostgres())
