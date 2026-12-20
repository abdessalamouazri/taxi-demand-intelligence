#!/bin/sh
# Creates or updates the Debezium connector (PUT is idempotent).
# Credentials come from the environment, never from the JSON file.
set -e
sed -e "s/__USER__/$POSTGRES_USER/" -e "s/__PASSWORD__/$POSTGRES_PASSWORD/" /debezium/fleet-drivers.json \
  | curl -sf -o /dev/null -X PUT -H "Content-Type: application/json" -d @- \
      http://connect:8083/connectors/fleet-drivers/config
echo "Connector fleet-drivers registered -> topic cdc.public.drivers"
