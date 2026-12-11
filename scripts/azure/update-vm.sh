#!/usr/bin/env bash
# Pulls the latest code on the VM and restarts Airflow + Superset
# (after you push changes to GitHub). Run in Azure Cloud Shell.
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
STATE="$PROJECT_ROOT/infra/azure/.deployment.json"
get() { jq -r ".$1" "$STATE"; }
az vm start -g "$(get resourceGroup)" -n "$(get vm)" -o none
az vm run-command invoke -g "$(get resourceGroup)" -n "$(get vm)" --command-id RunShellScript \
  --scripts @"$PROJECT_ROOT/infra/azure/vm/configure.sh" \
  --parameters "$(get keyVault)" "$(get databricksUrl)" \
    "$(az deployment group show -g "$(get resourceGroup)" -n iot-pipeline --query properties.outputs.eventHubsBootstrap.value -o tsv)" \
    "$(get branch)" "$(get storageAccount)" \
  --query "value[0].message" -o tsv | tail -n 20
