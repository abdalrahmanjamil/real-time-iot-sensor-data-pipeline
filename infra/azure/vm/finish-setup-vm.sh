#!/bin/bash
# Runs ON THE VM (via `az vm run-command`, as root) after the first Azure replay:
# creates the Synapse database, views and read-only login, imports the Azure
# Superset dashboard and points it at Synapse.
#
# Arguments: <key-vault-name> <synapse-serverless-endpoint> <storage-account> [views-only]
set -euo pipefail
KEY_VAULT="$1"; SYNAPSE="$2"; STORAGE="$3"; MODE="${4:-all}"
git -C /opt/iot/app pull --quiet || true
VM_DIR=/opt/iot/app/infra/azure/vm

token=$(curl -sf -H Metadata:true \
  "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://vault.azure.net" \
  | jq -r .access_token)
secret() {
  curl -sf -H "Authorization: Bearer $token" \
    "https://${KEY_VAULT}.vault.azure.net/secrets/$1?api-version=7.4" | jq -r .value
}

ADMIN_PASSWORD=$(secret synapse-sql-admin-password)
READER_PASSWORD=$(secret synapse-reader-password)
MASTER_KEY_PASSWORD=$(secret synapse-master-key-password)

cd "$VM_DIR"
run_in_superset() {
  docker compose --env-file .env exec -T \
    -e SYNAPSE_ADMIN_PASSWORD="$ADMIN_PASSWORD" superset "$@"
}

run_in_superset python /app/iot/synapse/apply_sql.py --server "$SYNAPSE" --database master \
  --user sqladminuser --password-env SYNAPSE_ADMIN_PASSWORD \
  --file /app/iot/synapse/01_master.sql --var "READER_PASSWORD=$READER_PASSWORD"

run_in_superset python /app/iot/synapse/apply_sql.py --server "$SYNAPSE" --database iot \
  --user sqladminuser --password-env SYNAPSE_ADMIN_PASSWORD \
  --file /app/iot/synapse/02_views.sql \
  --var "STORAGE_ACCOUNT=$STORAGE" --var "MASTER_KEY_PASSWORD=$MASTER_KEY_PASSWORD"

if [ "$MODE" = "views-only" ]; then
  echo "Synapse views updated."
  exit 0
fi

ENCODED=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$READER_PASSWORD")
run_in_superset superset import-dashboards \
  -p /app/iot/exports/iot_railway_track_monitoring_azure.zip -u admin
run_in_superset superset set-database-uri -d Synapse \
  -u "mssql+pymssql://superset_reader:${ENCODED}@${SYNAPSE}:1433/iot"
echo "Synapse views and the Superset dashboard are ready."
