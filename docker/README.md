# Docker stack

`compose.yaml` at the repo root includes one file per domain. Start everything with
`docker compose up -d`, or only what you work on by naming services.

| File | Services | UI / port |
|---|---|---|
| `storage.yml` | postgres, minio | Postgres `5432`, MinIO console http://localhost:9001 |
| `kafka.yml` | kafka, connect, connect-init, kafka-ui | Kafka UI http://localhost:8085, Connect `8083` |
| `ingestion.yml` | producer, fleet-simulator | — |
| `spark.yml` | spark-master, spark-worker | http://localhost:8080 |

## Partial starts

```bash
# Ingestion only (CDC + live stream into Kafka)
docker compose up -d postgres kafka connect connect-init kafka-ui producer fleet-simulator

# Spark + lake only
docker compose up -d minio spark-master spark-worker
```

## Notes

- Shared images are built by one service (`producer` builds `taxi-tools`, `spark-master`
  builds `taxi-spark`); the others reuse them with `pull_policy: never`.
- MinIO uses `bitnamilegacy/minio` because official MinIO images are no longer on Docker Hub.
