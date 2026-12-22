#!/bin/sh
# Least-privilege MinIO users (idempotent):
#   spark   -> read/write on bucket "lake" only (all Spark jobs, no admin rights)
#   analyst -> read-only on lake/gold/* (no Bronze/Silver, so no raw PII)
set -e
mc alias set lake http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for p in spark-lake analyst-gold-read; do
  mc admin policy create lake "$p" "/policies/$p.json" >/dev/null
done
mc admin user add lake "$SPARK_S3_ACCESS_KEY" "$SPARK_S3_SECRET_KEY" >/dev/null
mc admin user add lake "$ANALYST_S3_ACCESS_KEY" "$ANALYST_S3_SECRET_KEY" >/dev/null
mc admin policy attach lake spark-lake --user "$SPARK_S3_ACCESS_KEY" >/dev/null 2>&1 || true   # already attached
mc admin policy attach lake analyst-gold-read --user "$ANALYST_S3_ACCESS_KEY" >/dev/null 2>&1 || true
echo "minio users ready: $SPARK_S3_ACCESS_KEY (lake rw), $ANALYST_S3_ACCESS_KEY (gold read-only)"
