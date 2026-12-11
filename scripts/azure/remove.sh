#!/usr/bin/env bash
# Deletes ALL Azure resources of the project (the whole resource group) to stop
# every cost. Data in Azure (Delta tables, dashboards) is deleted too.
set -euo pipefail
[ $# -eq 1 ] || { echo "Usage: $0 <resource-group>"; exit 1; }
RG="$1"
echo "This permanently deletes resource group '$RG' and everything in it."
read -r -p "Type the resource group name to confirm: " answer
[ "$answer" = "$RG" ] || { echo "Cancelled."; exit 0; }
KV=$(az keyvault list -g "$RG" --query "[0].name" -o tsv 2>/dev/null || true)
az group delete -n "$RG" --yes
if [ -n "$KV" ]; then az keyvault purge -n "$KV" 2>/dev/null || true; fi
echo "Deleted."
