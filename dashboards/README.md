# Dashboards for cost attribution and auditability

Rather than ship a bespoke dashboard here, this folder points at the
**Databricks-maintained** dashboards that answer these questions. They are kept
current as the system tables evolve, which a hand-rolled copy in a sample repo
would not be.

All of them read Unity Catalog **system tables**, so there is nothing to ingest —
import, point at a warehouse, and they populate from your own history.

---

## Prerequisites

Grant read on the system schemas the dashboards use:

```sql
GRANT USE CATALOG ON CATALOG system              TO `platform_admins`;

GRANT USE SCHEMA  ON SCHEMA system.billing       TO `platform_admins`;
GRANT SELECT      ON SCHEMA system.billing       TO `platform_admins`;

GRANT USE SCHEMA  ON SCHEMA system.query         TO `platform_admins`;
GRANT SELECT      ON SCHEMA system.query         TO `platform_admins`;

GRANT USE SCHEMA  ON SCHEMA system.access        TO `platform_admins`;
GRANT SELECT      ON SCHEMA system.access        TO `platform_admins`;

GRANT USE SCHEMA  ON SCHEMA system.lakeflow      TO `platform_admins`;
GRANT SELECT      ON SCHEMA system.lakeflow      TO `platform_admins`;
```

Some system schemas must be enabled on the metastore before they collect data.
Check with `databricks system-schemas list <metastore-id>`.

---

## 1. Account Usage Dashboard v2.0 — start here

Version 2 of the account Usage Dashboard, distributed via the `databrickslabs`
sandbox repo. Six pages; the one that matters for tag-based attribution is
**Usage Analysis - Tag Matching**.

**Source:** https://github.com/databrickslabs/sandbox/tree/main/cost-observability

Answers:
- Total actual and **forecast** spend, by workspace and by product
- Top 10 objects by cost, and who owns them
- **Most popular tag key/value pairs in the account**, and spend per pair
- Which usage is *not* matched by a given tag (the coverage gap)

### Install

```bash
# 1. Download the dashboard file
curl -sL -o usage_v2.lvdash.json \
  "https://raw.githubusercontent.com/databrickslabs/sandbox/main/cost-observability/Account%20Usage%20Dashboard%20v2.lvdash.json"

# 2. Import it (base64-encode the file into the workspace import API)
python3 - <<'EOF'
import base64, json
raw = open('usage_v2.lvdash.json','rb').read()
json.dump({
  "path": "/Workspace/Users/<you>/Account Usage Dashboard v2.lvdash.json",
  "format": "AUTO", "overwrite": "true",
  "content": base64.b64encode(raw).decode()
}, open('import.json','w'))
EOF
databricks api post /api/2.0/workspace/import --profile <profile> --json @import.json

# 3. Attach a warehouse (it imports with none set, and every tile fails without one)
databricks api patch /api/2.0/lakeview/dashboards/<dashboard-id> \
  --profile <profile> --json '{"warehouse_id":"<warehouse-id>"}'
```

Or simply use the UI: **Dashboards → Create → Import dashboard from file**.

### Required system tables

All nine must be readable, or pages fail silently:

```
system.access.workspaces_latest    system.billing.usage
system.billing.list_prices         system.access.clean_room_events
system.serving.served_entities     system.compute.clusters
system.lakeflow.jobs               system.lakeflow.pipelines
system.compute.warehouses
```

Verify with `SELECT 1 FROM system.<schema>.<table> LIMIT 1` for each.

> **Not officially supported yet** — the README calls it a preview, and it is
> expected to land in the Account Console directly. Treat it as a very good
> starting point rather than a product.

### The query behind the Tag Matching page

Useful on its own if you only want the tag view:

```sql
SELECT tag_key, tag_value,
       COUNT(*)                        AS usage_records,
       ROUND(SUM(usage_quantity), 2)   AS dbus
FROM (
  SELECT explode(custom_tags) AS (tag_key, tag_value), usage_quantity
  FROM system.billing.usage
  WHERE usage_date >= DATEADD(DAY, -30, CURRENT_DATE())
    AND custom_tags IS NOT NULL
)
GROUP BY tag_key, tag_value
ORDER BY dbus DESC;
```

Watch for a `BudgetPolicyId` tag in the output — that is serverless usage being
attributed by a budget policy rather than by resource tags.

---

## 2. System Tables demo bundle (Databricks)

A set of official AI/BI dashboards installed together via `dbdemos`:

- Account-level consumption tracking
- DBU consumption forecast
- **Warehouse cost attribution** — the one for ad-hoc SQL spend
- Model serving cost attribution
- **UC and Volume analysis** — governance and access surface

**Source:** https://www.databricks.com/resources/demos/tutorials/governance/system-tables

```python
%pip install dbdemos
import dbdemos
dbdemos.install('uc-04-system-tables')
```

---

## 3. Jobs cost & performance (built into the docs)

Not a downloadable dashboard but a curated query set for job-level cost and
reliability — the fastest route to "which pipeline got more expensive."

**Source:** https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/jobs-cost

---

## 4. Budgets and serverless budget policies

Not dashboards, but the mechanism that makes serverless cost attributable at all.
A serverless budget policy stamps its tags onto serverless usage automatically,
with no user action — which matters because resource tags alone do not attribute
serverless DBUs.

- Budget policies: https://learn.microsoft.com/en-us/azure/databricks/admin/usage/budget-policies
- Budgets and alerts: https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/budgets

Set `budget_policy_id` on the job and pipeline in `resources/*.yml` once a policy
exists.

---

## What to use when

| Question | Where |
|---|---|
| Where is our spend going, by team? | Account Usage Dashboard v2 (Tag Matching page), or `sql/cost_attribution.sql` Q1 |
| What spend can we *not* attribute? | `sql/cost_attribution.sql` Q2 — run this first |
| Who runs the expensive ad-hoc queries? | `sql/cost_attribution.sql` Q4 |
| What exactly did they run? | `sql/cost_attribution.sql` Q6 (`statement_text`) |
| Who accessed this table, and when? | `sql/cost_attribution.sql` Q8 |
| Who granted them access? | `sql/cost_attribution.sql` Q9 |
| Did a pipeline silently stop? | `sql/cost_attribution.sql` Q10 |

The queries in [`../sql/cost_attribution.sql`](../sql/cost_attribution.sql) are all
verified against a live workspace. Use them directly, or as tiles in your own
dashboard.

---

## Reference

- System tables index: https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/
- Billing usage: https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/billing
- Query history (incl. `query_tags`): https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/query-history#query-tags
- Audit logs: https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/audit-logs
- Lineage: https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/lineage
- Jobs: https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/jobs
- AI/BI dashboards: https://learn.microsoft.com/en-us/azure/databricks/dashboards/
