#!/bin/sh
# Initializes Superset metadata, the admin user and the "serving" database connection.
set -e
superset db upgrade
superset fab create-admin --username "$ADMIN_USER" --password "$ADMIN_PASSWORD" \
  --firstname Admin --lastname User --email admin@example.com || true
superset init
superset set-database-uri --database_name serving --uri "$SERVING_URI"
python /app/roles.py   # read-only TaxiViewer role + viewer user
# Build the business dashboard once the web server answers (idempotent, never blocks startup)
(cd /app/dashboard && python build_dashboard.py || echo "dashboard build failed") &
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 120 "superset.app:create_app()"
