-- Serving layer: tables written by Spark (batch + speed), read by dashboards.
\connect serving

CREATE TABLE kpi_live (
    window_start TIMESTAMP NOT NULL,
    window_end   TIMESTAMP NOT NULL,
    trips        BIGINT    NOT NULL,
    revenue      DOUBLE PRECISION,
    avg_distance DOUBLE PRECISION,
    PRIMARY KEY (window_start)
);

-- Streaming monitor: one row per micro-batch (written by spark_jobs/common/progress.py).
CREATE TABLE stream_progress (
    ts                   TIMESTAMP NOT NULL,
    query                TEXT      NOT NULL,
    offsets_behind       DOUBLE PRECISION,   -- Kafka consumer lag (NULL for Delta sources)
    input_rows_per_s     DOUBLE PRECISION,
    processed_rows_per_s DOUBLE PRECISION,
    batch_rows           BIGINT,
    batch_ms             BIGINT,
    PRIMARY KEY (ts, query)
);

-- Model registry history for drift monitoring (written by spark_jobs/ml/train_demand.py).
CREATE TABLE model_runs (
    version    INT PRIMARY KEY,
    trained_at TIMESTAMP NOT NULL,
    algorithm  TEXT,
    rmse       DOUBLE PRECISION,
    mae        DOUBLE PRECISION,
    r2         DOUBLE PRECISION,
    test_from  TEXT
);
