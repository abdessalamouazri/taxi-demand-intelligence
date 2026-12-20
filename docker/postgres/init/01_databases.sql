-- One Postgres instance, one database per purpose.
CREATE DATABASE fleet;     -- operational source, captured by Debezium (CDC)
CREATE DATABASE serving;   -- Lambda serving layer, read by Superset and Grafana
CREATE DATABASE airflow;   -- Airflow metadata
CREATE DATABASE superset;  -- Superset metadata
