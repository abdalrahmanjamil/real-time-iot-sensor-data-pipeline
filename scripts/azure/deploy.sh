#!/usr/bin/env bash
# Deploys the whole project to Azure. Run it in Azure Cloud Shell (Bash):
#
#   git clone https://github.com/abdalrahmanjamil/real-time-iot-sensor-data-pipeline.git
#   cd real-time-iot-sensor-data-pipeline
#   ./scripts/azure/deploy.sh -g rg-iot-pipeline -l <region> -e <email> -i <your-public-ip>
#
# Creates: Event Hubs, ADLS Gen2, Databricks (+ jobs), Synapse serverless,
# Key Vault, Log Analytics, alert, budget, and a VM running Airflow + Superset.
# Safe to run again: existing resources and secrets are kept.
set -euo pipefail

usage() {
  cat <<USAGE
Usage: $0 -g <resource-group> -l <region> -e <alert-email> -i <your-public-ip>
          [-b <monthly-budget, default 40>] [-p <prefix, default iotrail>]
          [--branch <git branch, default: current branch>]
          [--compute vm|databricks  (default vm: Spark runs on the VM, no Databricks)]
          [--vm-size <VM size, default Standard_B4s_v2 (vm) / Standard_B2ms (databricks)>]
          [--node-type <Databricks 4-vCPU node, default Standard_D4ds_v5>]
          [--synapse-location <region for Synapse, default: same as -l>]
Check which sizes your region offers:  bash scripts/azure/check-sizes.sh <region>
Your public IP: open https://api.ipify.org on your own computer.
USAGE
  exit 1
}

RG=""; LOCATION=""; EMAIL=""; MY_IP=""; BUDGET=40; PREFIX=iotrail
VM_SIZE=""; NODE_TYPE=Standard_D4ds_v5; COMPUTE=vm; SYNAPSE_LOCATION=""
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BRANCH="$(git -C "$PROJECT_ROOT" rev-parse --abbrev-ref HEAD 2>/dev/null || echo main)"
REPO_URL="$(git -C "$PROJECT_ROOT" config --get remote.origin.url 2>/dev/null || true)"
REPO_URL="${REPO_URL:-https://github.com/abdalrahmanjamil/real-time-iot-sensor-data-pipeline.git}"
while [ $# -gt 0 ]; do
  case "$1" in
    -g) RG="$2"; shift 2 ;;
    -l) LOCATION="$2"; shift 2 ;;
    -e) EMAIL="$2"; shift 2 ;;
    -i) MY_IP="$2"; shift 2 ;;
    -b) BUDGET="$2"; shift 2 ;;
    -p) PREFIX="$2"; shift 2 ;;
    --branch) BRANCH="$2"; shift 2 ;;
    --vm-size) VM_SIZE="$2"; shift 2 ;;
    --node-type) NODE_TYPE="$2"; shift 2 ;;
    --compute) COMPUTE="$2"; shift 2 ;;
    --synapse-location) SYNAPSE_LOCATION="$2"; shift 2 ;;
    *) usage ;;
  esac
done
[ -n "$RG" ] && [ -n "$LOCATION" ] && [ -n "$EMAIL" ] && [ -n "$MY_IP" ] || usage
case "$COMPUTE" in
  vm) VM_SIZE="${VM_SIZE:-Standard_B4s_v2}"; DEPLOY_DATABRICKS=false; DAG=iot_replay_azure_vm ;;
  databricks) VM_SIZE="${VM_SIZE:-Standard_B2ms}"; DEPLOY_DATABRICKS=true; DAG=iot_replay_azure ;;
  *) usage ;;
esac

SECRET_SCOPE=iot-kv
DATABRICKS_APP_ID=2ff814a6-3304-4ab8-85cb-cd0e6f879c1d
STATE_FILE="$PROJECT_ROOT/infra/azure/.deployment.json"
step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
random_password() { echo "Aa1!$(openssl rand -base64 30 | tr -dc 'A-Za-z0-9' | head -c 24)"; }

step "Subscription"
az account show --query "{name:name, id:id, user:user.name}" -o table

step "Registering resource providers (first time only, can take a few minutes)"
PROVIDERS="Microsoft.EventHub Microsoft.Databricks Microsoft.Synapse Microsoft.KeyVault Microsoft.Storage
Microsoft.OperationalInsights Microsoft.Insights Microsoft.Consumption Microsoft.Compute Microsoft.Network
Microsoft.DevTestLab Microsoft.Sql"
for provider in $PROVIDERS; do az provider register --namespace "$provider" -o none; done
for provider in $PROVIDERS; do
  until [ "$(az provider show -n "$provider" --query registrationState -o tsv)" = "Registered" ]; do sleep 10; done
done

step "Preparing parameters"
DEPLOYER_ID=$(az ad signed-in-user show --query id -o tsv)
DATABRICKS_APP_OBJECT_ID=$(az ad sp show --id "$DATABRICKS_APP_ID" --query id -o tsv 2>/dev/null || true)
[ -f ~/.ssh/id_rsa.pub ] || ssh-keygen -t rsa -b 4096 -N "" -f ~/.ssh/id_rsa -q
SSH_KEY=$(cat ~/.ssh/id_rsa.pub)
# Reuse the Synapse admin password on re-runs (it is kept in Key Vault).
EXISTING_KV=$(az keyvault list -g "$RG" --query "[0].name" -o tsv 2>/dev/null || true)
SYNAPSE_PASSWORD=""
if [ -n "$EXISTING_KV" ]; then
  SYNAPSE_PASSWORD=$(az keyvault secret show --vault-name "$EXISTING_KV" -n synapse-sql-admin-password \
    --query value -o tsv 2>/dev/null || true)
fi
SYNAPSE_PASSWORD=${SYNAPSE_PASSWORD:-$(random_password)}

# Automatic VM shutdown (DevTestLab schedules) is not offered in every region.
AUTO_SHUTDOWN=false
if az provider show -n Microsoft.DevTestLab \
    --query "resourceTypes[?resourceType=='schedules'].locations[]" -o tsv \
    | tr -d ' ' | tr '[:upper:]' '[:lower:]' | grep -qx "$LOCATION"; then
  AUTO_SHUTDOWN=true
fi

step "Resource group $RG ($LOCATION)"
az group create -n "$RG" -l "$LOCATION" --tags project=real-time-iot-sensor-data-pipeline -o none

PARAMS=(
  prefix="$PREFIX"
  deployerObjectId="$DEPLOYER_ID"
  databricksAppObjectId="$DATABRICKS_APP_OBJECT_ID"
  clientIpAddress="$MY_IP"
  synapseSqlAdminPassword="$SYNAPSE_PASSWORD"
  alertEmail="$EMAIL"
  budgetAmount="$BUDGET"
  vmSshPublicKey="$SSH_KEY"
  repoUrl="$REPO_URL"
  repoBranch="$BRANCH"
  vmSize="$VM_SIZE"
  deployDatabricks="$DEPLOY_DATABRICKS"
  enableAutoShutdown="$AUTO_SHUTDOWN"
  synapseLocation="${SYNAPSE_LOCATION:-$LOCATION}"
)

step "Validating the Bicep template"
az deployment group validate -g "$RG" -f "$PROJECT_ROOT/infra/azure/main.bicep" -p "${PARAMS[@]}" -o none

step "Deploying Azure resources (10-20 minutes)"
OUTPUTS=$(az deployment group create -g "$RG" -n iot-pipeline \
  -f "$PROJECT_ROOT/infra/azure/main.bicep" -p "${PARAMS[@]}" \
  --query properties.outputs -o json)
out() { echo "$OUTPUTS" | jq -r ".$1.value"; }
STORAGE=$(out storageAccountName); BOOTSTRAP=$(out eventHubsBootstrap)
KV=$(out keyVaultName); KV_ID=$(out keyVaultResourceId); KV_URI=$(out keyVaultUri)
DATABRICKS_URL=$(out databricksWorkspaceUrl); SYNAPSE=$(out synapseServerlessEndpoint)
VM=$(out vmName); VM_FQDN=$(out vmFqdn); NSG=$(out vmNsgName)

if [ "$COMPUTE" = databricks ] && [ -z "$DATABRICKS_APP_OBJECT_ID" ]; then
  step "Allowing the Databricks secret scope to read Key Vault"
  DATABRICKS_APP_OBJECT_ID=$(az ad sp show --id "$DATABRICKS_APP_ID" --query id -o tsv)
  az role assignment create --assignee-object-id "$DATABRICKS_APP_OBJECT_ID" \
    --assignee-principal-type ServicePrincipal --role "Key Vault Secrets User" --scope "$KV_ID" -o none
fi

step "Storing passwords in Key Vault"
set_secret_once() {  # keep existing values so the VM and Synapse stay in sync
  local name="$1" value="$2"
  for _ in $(seq 1 30); do  # new role assignments can take a few minutes
    if az keyvault secret show --vault-name "$KV" -n "$name" -o none 2>/dev/null; then return 0; fi
    if az keyvault secret set --vault-name "$KV" -n "$name" --value "$value" -o none 2>/dev/null; then return 0; fi
    sleep 10
  done
  echo "Could not write $name to Key Vault $KV" >&2; return 1
}
set_secret_once synapse-sql-admin-password "$SYNAPSE_PASSWORD"
set_secret_once synapse-reader-password "$(random_password)"
set_secret_once synapse-master-key-password "$(random_password)"
set_secret_once airflow-admin-password "$(random_password)"
set_secret_once superset-admin-password "$(random_password)"

if [ "$COMPUTE" = databricks ]; then
step "Installing the Databricks CLI"
if ! command -v databricks >/dev/null 2>&1; then
  mkdir -p ~/bin
  url=$(curl -fsSL https://api.github.com/repos/databricks/cli/releases/latest \
    | jq -r '.assets[] | select(.name | test("linux_amd64.zip$")) | .browser_download_url')
  curl -fsSL -o /tmp/databricks.zip "$url"
  unzip -o -q /tmp/databricks.zip -d /tmp/databricks-cli
  mv /tmp/databricks-cli/databricks ~/bin/databricks
  export PATH="$HOME/bin:$PATH"
fi
databricks --version

export DATABRICKS_HOST="$DATABRICKS_URL" DATABRICKS_AUTH_TYPE=azure-cli
step "Connecting to Databricks ($DATABRICKS_URL)"
connected=false
for _ in $(seq 1 12); do
  if databricks current-user me -o json >/dev/null 2>&1; then connected=true; break; fi
  sleep 20
done
if [ "$connected" != true ]; then
  echo "Cannot sign in to the Databricks workspace yet. Open it once from the Azure portal"
  echo "(resource group $RG > Databricks > Launch Workspace), then run this script again."
  exit 1
fi

step "Secret scope '$SECRET_SCOPE' backed by Key Vault"
if ! databricks secrets list-scopes -o json | jq -e ".[] | select(.name == \"$SECRET_SCOPE\")" >/dev/null; then
  databricks secrets create-scope "$SECRET_SCOPE" --scope-backend-type AZURE_KEYVAULT \
    --resource-id "$KV_ID" --dns-name "$KV_URI"
fi

step "Deploying the Databricks jobs"
(cd "$PROJECT_ROOT" && databricks bundle deploy -t azure \
  --var "storage_account=$STORAGE" --var "eventhub_bootstrap=$BOOTSTRAP" --var "secret_scope=$SECRET_SCOPE" \
  --var "node_type=$NODE_TYPE")

if ! az keyvault secret show --vault-name "$KV" -n databricks-token -o none 2>/dev/null; then
  step "Creating a Databricks token for Airflow (90 days)"
  TOKEN=$(databricks tokens create --comment airflow-iot-pipeline --lifetime-seconds 7776000 -o json \
    | jq -r .token_value)
  az keyvault secret set --vault-name "$KV" -n databricks-token --value "$TOKEN" -o none
fi

fi

step "Starting Airflow + Superset (+ Spark) on the VM (first build takes 10-20 minutes)"
az vm start -g "$RG" -n "$VM" -o none
az vm run-command invoke -g "$RG" -n "$VM" --command-id RunShellScript \
  --scripts @"$PROJECT_ROOT/infra/azure/vm/configure.sh" \
  --parameters "$KV" "${DATABRICKS_URL:-none}" "$BOOTSTRAP" "$BRANCH" "$STORAGE" \
  --query "value[0].message" -o tsv | tail -n 25

cat > "$STATE_FILE" <<JSON
{"resourceGroup": "$RG", "keyVault": "$KV", "storageAccount": "$STORAGE",
 "synapseServerless": "$SYNAPSE", "vm": "$VM", "vmFqdn": "$VM_FQDN", "nsg": "$NSG",
 "databricksUrl": "${DATABRICKS_URL:-none}", "branch": "$BRANCH", "compute": "$COMPUTE"}
JSON

AIRFLOW_PW=$(az keyvault secret show --vault-name "$KV" -n airflow-admin-password --query value -o tsv)
SUPERSET_PW=$(az keyvault secret show --vault-name "$KV" -n superset-admin-password --query value -o tsv)
step "Done"
cat <<DONE
Airflow:    http://$VM_FQDN:8080   user: admin   password: $AIRFLOW_PW
Superset:   http://$VM_FQDN:8088   user: admin   password: $SUPERSET_PW
Databricks: ${DATABRICKS_URL:-not used (Spark runs on the VM)}
(Passwords are also in Key Vault $KV. Only your IP $MY_IP can open these pages.)

Next:
  1. In Airflow, trigger the DAG "$DAG" (try {"speed": 100, "max_events": 50000} first).
  2. When it succeeds, run:  ./scripts/azure/finish-setup.sh
  3. Open the "IoT Railway Track Monitoring (Azure)" dashboard in Superset.
DONE
if [ "$AUTO_SHUTDOWN" = true ]; then
  echo "The VM shuts down every day at 23:00 (Egypt time). Start it again with: az vm start -g $RG -n $VM"
else
  echo "Automatic shutdown is not available in $LOCATION. Stop the VM yourself when you finish:"
  echo "  az vm deallocate -g $RG -n $VM      (start again: az vm start -g $RG -n $VM)"
fi
