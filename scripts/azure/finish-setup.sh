#!/usr/bin/env bash
# Run in Azure Cloud Shell after the first successful "iot_replay_azure" run:
# creates the Synapse views over the Delta tables and the Superset dashboard.
set -euo pipefail
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
STATE="$PROJECT_ROOT/infra/azure/.deployment.json"
[ -f "$STATE" ] || { echo "Run ./scripts/azure/deploy.sh first."; exit 1; }
get() { jq -r ".$1" "$STATE"; }

az vm start -g "$(get resourceGroup)" -n "$(get vm)" -o none
az vm run-command invoke -g "$(get resourceGroup)" -n "$(get vm)" --command-id RunShellScript \
  --scripts @"$PROJECT_ROOT/infra/azure/vm/finish-setup-vm.sh" \
  --parameters "$(get keyVault)" "$(get synapseServerless)" "$(get storageAccount)" \
  --query "value[0].message" -o tsv | tail -n 30
echo
echo "Superset: http://$(get vmFqdn):8088  ->  Dashboards -> IoT Railway Track Monitoring (Azure)"
