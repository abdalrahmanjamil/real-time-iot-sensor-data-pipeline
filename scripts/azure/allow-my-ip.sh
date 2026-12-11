#!/usr/bin/env bash
# Your home IP changed? Allow the new one to open Airflow/Superset/SSH.
#   ./scripts/azure/allow-my-ip.sh <new-public-ip>      (see https://api.ipify.org)
set -euo pipefail
[ $# -eq 1 ] || { echo "Usage: $0 <your-public-ip>"; exit 1; }
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
STATE="$PROJECT_ROOT/infra/azure/.deployment.json"
get() { jq -r ".$1" "$STATE"; }
az network nsg rule update -g "$(get resourceGroup)" --nsg-name "$(get nsg)" \
  -n allow-owner-ssh-airflow-superset --source-address-prefixes "$1" -o none
echo "Allowed $1. Note: re-running deploy.sh needs -i $1 too."
