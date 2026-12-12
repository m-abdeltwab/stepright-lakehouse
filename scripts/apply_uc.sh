#!/usr/bin/env bash
set -euo pipefail

ACTION="${1:-plan}"        # Usage: plan | apply | destroy
VAR_FILE="${2:-dev.tfvars}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Automatically wire all 4 Layer 1 (infra/) outputs into Layer 2 (infra-uc/) via TF_VAR_*!
export TF_VAR_databricks_workspace_url="$(terraform -chdir="${REPO_ROOT}/infra" output -raw databricks_workspace_url)"
export TF_VAR_databricks_workspace_resource_id="$(terraform -chdir="${REPO_ROOT}/infra" output -raw databricks_workspace_resource_id)"
export TF_VAR_storage_account_name="$(terraform -chdir="${REPO_ROOT}/infra" output -raw storage_account_name)"
export TF_VAR_access_connector_id="$(terraform -chdir="${REPO_ROOT}/infra" output -raw access_connector_id)"

terraform -chdir="${REPO_ROOT}/infra-uc" "$ACTION" -var-file="$VAR_FILE"