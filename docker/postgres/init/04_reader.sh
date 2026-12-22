#!/bin/sh
# Read-only role for the dashboards (Superset, Grafana): SELECT on serving, nothing else.
# Default privileges also cover tables Spark recreates later (JDBC overwrite drops and recreates).
set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d serving <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'reader') THEN
    CREATE ROLE reader LOGIN PASSWORD '$READER_PASSWORD';
  END IF;
END \$\$;
-- Other databases (fleet holds PII) are closed to everyone but their owner.
REVOKE ALL ON DATABASE fleet, airflow, superset FROM PUBLIC;
GRANT CONNECT ON DATABASE serving TO reader;
GRANT USAGE ON SCHEMA public TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO reader;
ALTER DEFAULT PRIVILEGES FOR ROLE "$POSTGRES_USER" IN SCHEMA public GRANT SELECT ON TABLES TO reader;
SQL
