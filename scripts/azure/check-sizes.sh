#!/usr/bin/env bash
# Shows which VM sizes this subscription can use in a region.
#   bash scripts/azure/check-sizes.sh uaenorth
# "available" = can be used. Pick one 2-vCPU/8 GB size for --vm-size
# and one 4-vCPU size for --node-type (Databricks).
set -euo pipefail
LOCATION="${1:?Usage: $0 <region>}"
VM_CANDIDATES="Standard_B2ms Standard_B2as_v2 Standard_B2s_v2 Standard_D2as_v5 Standard_D2s_v5 Standard_D2ads_v5 Standard_D2as_v6 Standard_D2s_v6 Standard_D2s_v3 Standard_DS2_v2"
NODE_CANDIDATES="Standard_D4ds_v5 Standard_D4s_v5 Standard_D4as_v5 Standard_D4ads_v5 Standard_D4s_v3 Standard_DS3_v2 Standard_D4ds_v4 Standard_E4ds_v5"
skus=$(az vm list-skus -l "$LOCATION" --resource-type virtualMachines \
  --query "[].{name:name, restricted:length(restrictions)}" -o tsv)
show() {
  printf '\n%s\n' "$1"
  for size in $2; do
    line=$(echo "$skus" | awk -v s="$size" '$1 == s {print $2}')
    if [ -z "$line" ]; then status="not offered"
    elif [ "$line" = "0" ]; then status="available"
    else status="restricted"; fi
    printf '  %-22s %s\n' "$size" "$status"
  done
}
show "VM for Airflow + Superset (--vm-size):" "$VM_CANDIDATES"
show "Databricks node (--node-type):" "$NODE_CANDIDATES"
