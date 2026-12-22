# Taxi Demand Intelligence

End-to-end Big Data decision platform (EMSI — Processus Décisionnel Big Data).
Forecasts NYC taxi demand per zone and per hour from the public
[NYC TLC Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

Team: **Abdessalam Ouazri**, **Moad Berami** — Supervisor: **Pr. Fadwa Fathi**

## Architecture: Lambda + medallion

```
Parquet history ──Spark batch──┐
Live producer ────Kafka────────┼──> BRONZE ──GX──> SILVER ──> GOLD ──> Postgres serving
Postgres fleet ──Debezium CDC──┘   (Delta Lake on MinIO)          │
                                                                   ├─ Spark MLlib + MLflow
        speed layer: Kafka ──Structured Streaming──> live KPIs ────┤
                                                                   ├─ Superset (business)
                         orchestration: Airflow                   └─ Grafana (real time)
```

## Repository layout

| Path | Content |
|---|---|
| `compose.yaml` | Entry point, includes the files in `docker/` |
| `docker/` | One compose file per domain + Dockerfiles and configs |
| `scripts/` | Data download helpers |
| `ingestion/` | Live trip producer, fleet simulator, Debezium connector |
| `spark_jobs/` | Bronze / Silver / Gold (star schema, cubes) / ML / GDPR / maintenance Spark jobs |
| `airflow/dags/` | Batch pipeline DAG |
| `tests/` | Unit tests (shared transforms) and end-to-end smoke test |
| `governance/` | Metadata catalog as code (owners, PII, retention, lineage, access) |
| `docs/` | Cahier des charges |

## Quick start

```bash
cp .env.example .env
python scripts/download_tlc.py --history 2024-01 2024-06 --replay 2024-07   # ~20M trips
docker compose up -d --build
```

The full stack needs about 16 GB of RAM. Remove groups from `COMPOSE_PROFILES` in `.env`
(`streaming`, `ml`, `orchestration`, `viz`) to run a lighter stack; see `docker/README.md`.

The producer replays the newest month in `data/raw/replay/`: download the next month
(`--replay 2024-08`) to continue the live stream after a full month has been replayed.

## Running the pipeline

| What | How |
|---|---|
| Live path (always on) | `producer` → Kafka → `stream-bronze` → `stream-speed` → Postgres `kpi_live` → Grafana |
| CDC | `fleet-simulator` writes to Postgres → Debezium → Kafka → `stream-bronze` |
| Batch path | Airflow DAG `taxi_pipeline` (http://localhost:8088): Bronze → Silver + GX → Gold (star, cubes) → train → score → smoke test |
| Maintenance | Same DAG: Bronze purge (30 days) → OPTIMIZE + VACUUM |
| GDPR erasure | `docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/gdpr/erase_driver.py <driver_id>` |
| Unit tests | `docker compose exec -e SPARK_MASTER=local[1] airflow bash -c "cd /opt/jobs && /opt/spark/bin/spark-submit /opt/tests/test_transforms.py"` |
| Smoke test | `docker compose exec airflow bash -c "cd /opt/jobs && /opt/spark/bin/spark-submit /opt/tests/smoke_test.py"` |

## Dashboards

| Dashboard | URL | Content |
|---|---|---|
| Superset "Taxi Demand - Business" | http://localhost:8089/superset/dashboard/taxi-business/ | KPIs, revenue by zone, hour × weekday heatmap, payment modes, forecast vs actual, next-hour busiest zones |
| Grafana "Taxi - Live operations" | http://localhost:3000/d/taxi-live | trips and revenue per minute, Kafka ingest rates |
| Grafana "Taxi - Platform health & model" | http://localhost:3000/d/taxi-platform | service health, end-to-end freshness, Kafka consumer lag, micro-batch metrics, model drift |

Both are provisioned as code (`docker/superset/dashboard/`, `docker/grafana/dashboards/`).

Quality reports from Great Expectations are written to `data/quality/`.
The metadata catalog (owners, PII, lineage) is `governance/catalog.yml`.

## Known limits (for the report)

- **GDPR physical deletion takes up to ~24 h**: the erasure job deletes logically at once, and the
  daily maintenance VACUUM (24 h retention on PII tables) removes the old files. VACUUM 0 is
  never used: we tried it and it corrupted a table by deleting a file a stream was committing.
- **Kafka keeps erased data up to 7 days** (topic retention); a Bronze rebuild from Kafka in that
  window must be followed by re-running the erasures listed in `gdpr/erasure_log`.
- The live stream is a **replay** of a TLC month shifted to "now", not a native feed.
- **Live KPIs lag ~3-4 minutes**: three chained 30 s micro-batch stages on one core each
  (Bronze → Silver → KPI). More worker cores or shorter triggers would lower it.
- Spark does not commit Kafka consumer-group offsets, so consumer lag is reported by the
  Spark Kafka source itself (`serving.stream_progress`), not by kafka-exporter.
- `bitnamilegacy/minio` is a frozen image (official MinIO images left Docker Hub).
