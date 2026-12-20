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
| `spark_jobs/` | Bronze / Silver / Gold / ML / GDPR Spark jobs |
| `airflow/dags/` | Batch pipeline DAG |
| `docs/` | Cahier des charges |

## Quick start

```bash
cp .env.example .env
python scripts/download_tlc.py --history 2024-01 2024-06 --replay 2024-07   # ~20M trips
docker compose up -d --build
```

The full stack needs about 16 GB of RAM. See `docker/README.md` to start only part of it.

## Running the pipeline

| What | How |
|---|---|
| Live path (always on) | `producer` → Kafka → `stream-bronze` → `stream-speed` → Postgres `kpi_live` → Grafana |
| CDC | `fleet-simulator` writes to Postgres → Debezium → Kafka → `stream-bronze` |
| Batch path | Airflow DAG `taxi_pipeline` (http://localhost:8088): Bronze → Silver + GX → Gold → train → score |
| GDPR erasure | `docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/gdpr/erase_driver.py <driver_id>` |

Quality reports from Great Expectations are written to `data/quality/`.
The metadata catalog (owners, PII, lineage) is `governance/catalog.yml`.

## Known limits (for the report)

- **VACUUM RETAIN 0 HOURS** is required to physically erase GDPR data, but Delta warns it can
  remove files of an in-flight concurrent write. Run erasures in a quiet window, or stop
  `stream-bronze`/`stream-speed` for the few minutes it takes.
- The live stream is a **replay** of July 2024 shifted to "now", not a native feed.
- `bitnamilegacy/minio` is a frozen image (official MinIO images left Docker Hub).
