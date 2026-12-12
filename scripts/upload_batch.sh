#!/usr/bin/env bash
set -euo pipefail

BATCH="${1:-0}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="${REPO_ROOT}/raw_sources/batch_${BATCH}"

if [[ ! -d "$SRC_DIR" ]]; then
  echo "ERROR: Local batch folder not found: ${SRC_DIR}" >&2
  echo "Generate it first with: uv run python data_generator.py --batch ${BATCH} --output-dir ./raw_sources" >&2
  exit 1
fi

# Grab exact live names from Terraform outputs (zero hardcoding, zero stale .env!)
SA_NAME="$(terraform -chdir="${REPO_ROOT}/infra" output -raw storage_account_name)"
CATALOG_NAME="$(terraform -chdir="${REPO_ROOT}/infra-uc" output -raw catalog_name)"

echo "Uploading batch_${BATCH} -> abfss://staging@${SA_NAME}.dfs.core.windows.net/${CATALOG_NAME}/batch_${BATCH}"

az storage blob upload-batch \
  --account-name "$SA_NAME" \
  --destination staging \
  --destination-path "${CATALOG_NAME}/batch_${BATCH}" \
  --source "$SRC_DIR" \
  --auth-mode login \
  --overwrite

# Verify live in Azure ADLS Gen2
az storage fs file list \
  --account-name "$SA_NAME" \
  --file-system staging \
  --path "${CATALOG_NAME}/batch_${BATCH}" \
  --auth-mode login \
  --output table