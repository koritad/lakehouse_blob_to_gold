#!/usr/bin/env bash
#
# One-time setup: catalog, schemas and the landing volume.
#
# Why SQL DDL rather than `databricks catalogs create`: on workspaces with
# Default Storage enabled, the REST call demands an explicit storage_root and
# then rejects the metastore's own root as "external location does not exist".
# SQL DDL handles Default Storage correctly.
#
# If you lack CREATE CATALOG on the metastore, pass the name of a catalog that
# already exists -- the script detects it and only creates the schemas and
# volume inside it.
#
# Usage: ./scripts/setup.sh <profile> <warehouse_id> [catalog]
#
#   profile       Databricks CLI profile (see: databricks auth profiles)
#   warehouse_id  SQL warehouse that runs the DDL (see: databricks warehouses list)
#   catalog       Target catalog name (default: demo_lakehouse)
#
set -euo pipefail

PROFILE="${1:?usage: setup.sh <profile> <warehouse_id> [catalog]}"
WAREHOUSE="${2:?usage: setup.sh <profile> <warehouse_id> [catalog]}"
CATALOG="${3:-demo_lakehouse}"

# Run a statement. Returns non-zero on failure unless $2 is "allow_fail".
run_sql() {
  local sql="$1"
  local mode="${2:-strict}"
  local payload
  payload=$(python3 -c '
import json, sys
print(json.dumps({"statement": sys.argv[1], "warehouse_id": sys.argv[2], "wait_timeout": "50s"}))
' "$sql" "$WAREHOUSE")

  databricks api post /api/2.0/sql/statements/ --profile "$PROFILE" --json "$payload" \
    | MODE="$mode" python3 -c '
import json, os, sys
d = json.load(sys.stdin)
st = d.get("status", {})
if st.get("state") == "SUCCEEDED":
    print(f"    OK   {sys.argv[1][:72]}")
else:
    err = st.get("error", {}).get("message", "")
    if os.environ.get("MODE") == "allow_fail":
        print(f"    SKIP {sys.argv[1][:72]}")
        if err:
            print(f"         {err[:200]}")
        sys.exit(0)
    print(f"    FAIL {sys.argv[1][:72]}")
    if err:
        print(f"         {err[:300]}")
    sys.exit(1)
' "$sql"
}

# Does the catalog already exist and can we see it?
catalog_exists() {
  databricks catalogs get "$CATALOG" --profile "$PROFILE" >/dev/null 2>&1
}

echo "==> Target: catalog '$CATALOG' in profile '$PROFILE'"

if catalog_exists; then
  echo "    Catalog already exists -- skipping CREATE CATALOG"
else
  echo "==> Creating catalog"
  run_sql "CREATE CATALOG IF NOT EXISTS ${CATALOG} COMMENT 'Blob-to-gold reference implementation'"
fi

echo "==> Creating schemas"
for SCHEMA in landing bronze silver gold; do
  run_sql "CREATE SCHEMA IF NOT EXISTS ${CATALOG}.${SCHEMA}"
done

echo "==> Creating landing volume"
run_sql "CREATE VOLUME IF NOT EXISTS ${CATALOG}.landing.landing COMMENT 'Stands in for the object-storage landing zone'"

echo
echo "==> Done. Landing path:"
echo "    /Volumes/${CATALOG}/landing/landing/"
echo
echo "    Next: python3 scripts/generate_mock_data.py"
echo "          databricks bundle deploy -t dev --profile ${PROFILE} \\"
echo "            --var=\"catalog=${CATALOG}\" --var=\"warehouse_id=${WAREHOUSE}\""
