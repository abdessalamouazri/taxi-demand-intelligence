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
