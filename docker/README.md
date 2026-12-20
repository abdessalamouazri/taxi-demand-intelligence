# Docker stack

`compose.yaml` at the repo root includes one file per domain. Start everything with
`docker compose up -d`, or only what you work on by naming services.

| File | Services | UI / port |
|---|---|---|
| `storage.yml` | postgres, minio | Postgres `5432`, MinIO console http://localhost:9001 |
| `kafka.yml` | kafka, connect, connect-init, kafka-ui | Kafka UI http://localhost:8085, Connect `8083` |
| `ingestion.yml` | producer, fleet-simulator | — |
| `spark.yml` | spark-master, spark-worker, stream-bronze, stream-speed | http://localhost:8080 |
| `mlflow.yml` | mlflow | http://localhost:5000 |
| `airflow.yml` | airflow | http://localhost:8088 |
| `viz.yml` | superset, grafana, prometheus, kafka-exporter | Superset http://localhost:8089, Grafana http://localhost:3000 |

Logins for Airflow, Superset and Grafana: `ADMIN_USER` / `ADMIN_PASSWORD` from `.env`.

## Partial starts

```bash
# Ingestion only (CDC + live stream into Kafka)
docker compose up -d postgres kafka connect connect-init kafka-ui producer fleet-simulator

# Spark + lake only
docker compose up -d minio spark-master spark-worker

# Run one batch job by hand (same command Airflow uses)
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/silver/trips_batch.py
```

## Memory budget (worker = 4 cores, 8 GB)

| App | Cores | Executor memory |
|---|---|---|
| stream-bronze | 1 | 1 GB |
| stream-speed | 1 | 1 GB |
| one batch job at a time (Airflow) | 2 | 3 GB |

## Notes

- Shared images are built by one service (`producer` builds `taxi-tools`, `spark-master`
  builds `taxi-spark`); the others reuse them with `pull_policy: never`.
- `airflow` is built from the same Dockerfile (`target: airflow`), so the DAG runs jobs with
  exactly the Spark, Delta and Python setup of the cluster.
- `spark-defaults.conf` is mounted, not baked: edit it and restart the containers.
- MinIO uses `bitnamilegacy/minio` because official MinIO images are no longer on Docker Hub.
