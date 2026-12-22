# Docker stack

`compose.yaml` at the repo root includes one file per domain. `docker compose up -d` starts the
core (storage, Kafka/Debezium, Spark) plus the profiles listed in `COMPOSE_PROFILES` (`.env`).

| File | Services | UI / port |
|---|---|---|
| `storage.yml` | postgres, minio, minio-init | Postgres `5432`, MinIO console http://localhost:9001 |
| `kafka.yml` | kafka, connect, connect-init, kafka-ui | Kafka UI http://localhost:8085, Connect `8083` |
| `ingestion.yml` | producer, fleet-simulator | — |
| `spark.yml` | spark-master, spark-worker, stream-bronze, stream-speed | http://localhost:8080 |
| `mlflow.yml` | mlflow | http://localhost:5000 |
| `airflow.yml` | airflow | http://localhost:8088 |
| `viz.yml` | superset, grafana, prometheus, kafka-exporter | Superset http://localhost:8089, Grafana http://localhost:3000 |

## Accounts (all secrets in `.env`)

| Who | Account | Rights |
|---|---|---|
| Admins | `ADMIN_USER` on Airflow, Superset, Grafana | full |
| Business users | Superset `viewer` (role TaxiViewer) | dashboards read-only, serving DB only, no SQL Lab |
| Superset, Grafana | Postgres `reader` | SELECT on `serving` only, no access to `fleet` (PII) |
| Spark jobs, Airflow | MinIO `spark` | read/write on bucket `lake`, no admin |
| Analysts | MinIO `analyst` | read-only on `lake/gold/*` |

`minio-init` (one-shot) creates the MinIO users and policies from `docker/minio/`.

## Profiles and partial starts

| Profile | Services |
|---|---|
| (core, always) | postgres, minio, minio-init, kafka, connect, connect-init, spark-master, spark-worker |
| `streaming` | producer, fleet-simulator, stream-bronze, stream-speed |
| `ml` | mlflow |
| `orchestration` | airflow |
| `viz` | superset, grafana, prometheus, kafka-exporter, kafka-ui |

```bash
# Core + live path only (no dashboards, no Airflow)
COMPOSE_PROFILES=streaming docker compose up -d

# Run one batch job by hand (same command Airflow uses)
docker exec spark-master /opt/spark/bin/spark-submit /opt/jobs/silver/trips_batch.py
```

## Memory budget (worker = 4 cores, 8 GB)

| App | Cores | Executor memory |
|---|---|---|
| stream-bronze | 1 | 1 GB |
| stream-speed | 1 | 1 GB |
| one batch job at a time (Airflow pool `spark`, 1 slot) | 2 | 3 GB |

## Notes

- Shared images are built by one service (`producer` builds `taxi-tools`, `spark-master`
  builds `taxi-spark`); the others reuse them with `pull_policy: never`.
- `airflow` is built from the same Dockerfile (`target: airflow`), so the DAG runs jobs with
  exactly the Spark, Delta and Python setup of the cluster.
- `spark-defaults.conf` is mounted, not baked: edit it and restart the containers.
- MinIO uses `bitnamilegacy/minio` because official MinIO images are no longer on Docker Hub.
- Kafka stores its log on the `kafka_data` volume (`KAFKA_LOG_DIRS`); without it, removing the
  container loses every topic and offset.
- Prometheus scrapes Spark (built-in PrometheusServlet), MinIO, Grafana and kafka-exporter.
