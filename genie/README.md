# Genie space — Gold desk analytics

A version-controlled [Genie space](https://docs.databricks.com/genie/) over the
**gold** layer, so a trader can ask the serving tables questions in natural
language. It is the "natural-language query" box in the top-level diagram.

`gold_desk_analytics.genie.json` is the parsed `serialized_space` object (readable
and diffable). It points at the two gold models:

| Table | Answers |
|---|---|
| `gold_desk_daily_summary` | Per-desk, per-day price/position/volume — both desks |
| `gold_agri_price_vs_usda` | Agriculture prices vs USDA fundamentals (Marketplace) |

It ships six sample questions, five certified example queries, and a single
`text_instructions` block encoding the grain, the units caveat on
`desk_to_usda_price_index`, and the `supply_condition` thresholds — the domain
context Genie needs to answer accurately.

## Prerequisites

- The gold layer is deployed and populated (run the pipeline + `dbt build` first —
  see the top-level README Quickstart).
- A SQL warehouse (`databricks warehouses list --profile <profile>`).
- A workspace folder to hold the space (`parent_path` must already exist).

## Deploy

The JSON uses the repo's default catalog, `demo_lakehouse`. **If you deployed the
bundle with a different `project`/`catalog`, remap the catalog first** — the tables
are referenced as `<catalog>.gold.<table>`:

```bash
# Only if your catalog is NOT demo_lakehouse (e.g. project=acme -> acme_lakehouse):
python3 -c "import sys;p=sys.argv[1];open(p,'w').write(open(p).read().replace('demo_lakehouse','acme_lakehouse'))" \
  genie/gold_desk_analytics.genie.json
```

Then create the space (fill in your own profile and warehouse):

```bash
PROFILE=<profile>          # databricks auth profiles
WAREHOUSE=<warehouse-id>   # databricks warehouses list --profile $PROFILE
PARENT=/Workspace/Users/$(databricks current-user me --profile $PROFILE | jq -r .userName)/genie_spaces

# parent_path must exist first, or create-space fails with "Tree node ... does not exist"
databricks workspace mkdirs "$PARENT" --profile $PROFILE

databricks genie create-space --profile $PROFILE --json "{
  \"warehouse_id\": \"$WAREHOUSE\",
  \"title\": \"Gold desk analytics\",
  \"description\": \"Natural-language questions over the blob-to-gold serving layer\",
  \"parent_path\": \"$PARENT\",
  \"serialized_space\": $(cat genie/gold_desk_analytics.genie.json | jq -c '.' | jq -Rs '.')
}"
```

## Iterate

Edit the JSON, then push it back (get the space id from `databricks genie list-spaces`):

```bash
databricks genie update-space <SPACE_ID> --profile $PROFILE \
  --json "{\"serialized_space\": $(cat genie/gold_desk_analytics.genie.json | jq -c '.' | jq -Rs '.')}"
```

Export a live space back to this file (requires CAN EDIT):

```bash
databricks genie get-space <SPACE_ID> --include-serialized-space -o json --profile $PROFILE \
  | jq '.serialized_space | fromjson' > genie/gold_desk_analytics.genie.json
```

## Notes

- `sample_questions`, `example_question_sqls` and `text_instructions` each need a
  unique 32-char hex `id`; the JSON uses a `1…`/`2…`/`3…` prefix scheme so the ids
  stay unique across all three lists and sorted within each.
- `text_instructions` accepts **at most one** item — all guidance is merged into it.
- `desk_to_usda_price_index` is an **index, not a currency gap** (EUR/lot vs
  USD/bushel are intentionally not reconciled); the instructions tell Genie so it
  never reports it as an absolute price difference.
