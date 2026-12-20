"""Writes small result sets into the Postgres serving database (Lambda serving layer)."""
import psycopg2
from psycopg2.extras import execute_values

from common.config import PG_PROPS


def upsert(table: str, rows: list[tuple], columns: list[str], key: list[str]) -> None:
    if not rows:
        return
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key)
    sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates}")
    with psycopg2.connect(host="postgres", dbname="serving", user=PG_PROPS["user"],
                          password=PG_PROPS["password"]) as conn, conn.cursor() as cur:
        execute_values(cur, sql, rows)
