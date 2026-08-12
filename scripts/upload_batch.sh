#!/usr/bin/env bash
# Upload one batch of mock files to the landing volume -- this is the
# "Airflow just dropped a file" moment. Run it again to demonstrate that Auto
# Loader picks up ONLY the new file, not the whole directory.
#
# Usage: ./scripts/upload_batch.sh <profile> [catalog] [local_dir]
set -euo pipefail

PROFILE="${1:?usage: upload_batch.sh <profile> [catalog] [local_dir]}"
CATALOG="${2:-demo_lakehouse}"
LOCAL_DIR="${3:-/tmp/blob_to_gold_landing}"

DEST="dbfs:/Volumes/$CATALOG/landing/landing"

for DESK in agriculture oil; do
  if [ -d "$LOCAL_DIR/$DESK" ]; then
    echo "==> Uploading $DESK files to $DEST/$DESK/"
    databricks fs cp -r --overwrite \
      "$LOCAL_DIR/$DESK" "$DEST/$DESK" --profile "$PROFILE"
  fi
done

echo "==> Landing zone now contains:"
databricks fs ls "$DEST/agriculture" --profile "$PROFILE" || true
databricks fs ls "$DEST/oil" --profile "$PROFILE" || true
