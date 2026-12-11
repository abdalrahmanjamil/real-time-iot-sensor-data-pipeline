#!/bin/bash
# Runs ON THE VM (via `az vm run-command`, as root). Reads secrets from Key Vault
# with the VM's managed identity, writes the Compose .env, and starts
# Airflow + Superset + PostgreSQL. Safe to run again (keeps existing secrets).
#
# Arguments: <key-vault-name> <databricks-url or "none"> <event-hubs-bootstrap> <git-branch>
#            <storage-account>
# databricks-url "none" means Spark runs on this VM (compose profile vmspark).
set -euo pipefail
KEY_VAULT="$1"; DATABRICKS_HOST="$2"; EVENTHUB_BOOTSTRAP="$3"; BRANCH="$4"; STORAGE="$5"
[ "$DATABRICKS_HOST" = "none" ] && DATABRICKS_HOST=""
APP=/opt/iot/app
VM_DIR="$APP/infra/azure/vm"
ENV_FILE="$VM_DIR/.env"

echo "Waiting for cloud-init to finish..."
cloud-init status --wait >/dev/null || true
test -f /opt/iot/data/OnboardEU/Y617_3285050.h5 || {
  mkdir -p /opt/iot/data/OnboardEU
  curl -fL --retry 5 -o /opt/iot/data/OnboardEU/Y617_3285050.h5 \
    "https://zenodo.org/records/16980643/files/Y617_3285050.h5?download=1"
}

git -C "$APP" fetch --quiet origin "$BRANCH"
git -C "$APP" checkout --quiet "$BRANCH"
git -C "$APP" reset --quiet --hard "origin/$BRANCH"

token=""
for _ in $(seq 1 30); do
  token=$(curl -sf -H Metadata:true \
    "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://vault.azure.net" \
    | jq -r .access_token) && [ -n "$token" ] && break
  sleep 10
done

secret() {
  local value=""
  for _ in $(seq 1 30); do  # role assignments can take a few minutes
    value=$(curl -sf -H "Authorization: Bearer $token" \
      "https://${KEY_VAULT}.vault.azure.net/secrets/$1?api-version=7.4" | jq -r .value) \
      && [ -n "$value" ] && [ "$value" != "null" ] && { echo "$value"; return 0; }
    sleep 10
  done
  echo "Cannot read secret $1 from Key Vault $KEY_VAULT" >&2
  return 1
}

existing() { [ -f "$ENV_FILE" ] && grep -E "^$1=" "$ENV_FILE" | head -1 | cut -d= -f2- || true; }
random_hex() { openssl rand -hex 32; }
fernet() { openssl rand -base64 32 | tr '+/' '-_'; }

POSTGRES_PASSWORD=$(existing POSTGRES_PASSWORD); POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-$(random_hex)}
AIRFLOW_FERNET_KEY=$(existing AIRFLOW_FERNET_KEY); AIRFLOW_FERNET_KEY=${AIRFLOW_FERNET_KEY:-$(fernet)}
AIRFLOW_JWT_SECRET=$(existing AIRFLOW_JWT_SECRET); AIRFLOW_JWT_SECRET=${AIRFLOW_JWT_SECRET:-$(random_hex)}
SUPERSET_SECRET_KEY=$(existing SUPERSET_SECRET_KEY); SUPERSET_SECRET_KEY=${SUPERSET_SECRET_KEY:-$(random_hex)}

umask 077
cat > "$ENV_FILE" <<ENV
POSTGRES_PASSWORD=$POSTGRES_PASSWORD
AIRFLOW_FERNET_KEY=$AIRFLOW_FERNET_KEY
AIRFLOW_JWT_SECRET=$AIRFLOW_JWT_SECRET
SUPERSET_SECRET_KEY=$SUPERSET_SECRET_KEY
AIRFLOW_ADMIN_PASSWORD=$(secret airflow-admin-password)
SUPERSET_ADMIN_PASSWORD=$(secret superset-admin-password)
AZURE_EVENTHUB_BOOTSTRAP=$EVENTHUB_BOOTSTRAP
AZURE_EVENTHUB_CONNECTION_STRING=$(secret eventhub-send-connection-string)
AZURE_EVENTHUB_LISTEN_CONNECTION_STRING=$(secret eventhub-listen-connection-string)
AZURE_STORAGE_ACCOUNT=$STORAGE
AZURE_STORAGE_KEY=$(secret storage-account-key)
SPARK_DELTA_PACKAGES=io.delta:delta-spark_2.13:4.4.1,org.apache.hadoop:hadoop-azure:3.5.0
DATABRICKS_HOST=$DATABRICKS_HOST
DATABRICKS_TOKEN=$([ -n "$DATABRICKS_HOST" ] && secret databricks-token || true)
COMPOSE_PROFILES=$([ -z "$DATABRICKS_HOST" ] && echo vmspark || true)
ENV

cd "$VM_DIR"
if [ -z "$DATABRICKS_HOST" ]; then export COMPOSE_PROFILES=vmspark; fi
docker compose --env-file "$ENV_FILE" up -d --build
docker compose --env-file "$ENV_FILE" ps
echo "Airflow and Superset are starting (first start takes a few minutes)."
