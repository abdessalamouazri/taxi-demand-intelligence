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
