-- =============================================================================
-- Tagging ad-hoc SQL for cost attribution and auditability
-- =============================================================================
--
-- Resource tags (set on jobs and pipelines in the bundle) attribute SCHEDULED
-- work. They do nothing for a human opening the SQL editor and running a query.
--
-- QUERY_TAGS fills that gap. Tags are set per session and land in
-- system.query.history.query_tags, so ad-hoc spend can be grouped by team,
-- desk, ticket or purpose rather than only by individual user.
--
-- SYNTAX (exact -- the parser is strict):
--
--   SET QUERY_TAGS['key'] = 'value';     -- single quotes, one key per statement
--   SET QUERY_TAGS;                      -- show current tags
--   UNSET QUERY_TAGS;                    -- clear
--
-- Gotchas found in practice:
--   * Double quotes are rejected. Use single quotes.
--   * Comma-separated key:value lists in one SET are rejected. One key per
--     statement.
--   * Chaining several SET statements plus a query into a single
--     multi-statement API call fails. Send them as separate statements, or
--     put them at the top of a notebook/SQL editor session.
--   * query_tags is populated for queries on SQL WAREHOUSES.
--   * Tags apply for the rest of the session. A new session starts untagged.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Pattern 1: an analyst exploring, attributing to their desk
-- -----------------------------------------------------------------------------
SET QUERY_TAGS['team']    = 'agriculture-desk';
SET QUERY_TAGS['purpose'] = 'adhoc-exploration';

-- ... then run whatever you like; every query in this session carries the tags
SELECT product_code, ROUND(AVG(price), 2) AS avg_price
FROM my_catalog.silver.silver_prices_unioned
WHERE desk = 'agriculture'
GROUP BY product_code;


-- -----------------------------------------------------------------------------
-- Pattern 2: investigating an incident, attributable to a ticket
-- -----------------------------------------------------------------------------
SET QUERY_TAGS['purpose'] = 'incident';
SET QUERY_TAGS['ticket']  = 'INC-4821';

-- Anything run now is traceable back to the incident, including its cost.


-- -----------------------------------------------------------------------------
-- Pattern 3: a scheduled report or external tool
--    Tag by the consumer so BI spend can be separated from human exploration.
-- -----------------------------------------------------------------------------
SET QUERY_TAGS['team']      = 'risk';
SET QUERY_TAGS['purpose']   = 'scheduled-report';
SET QUERY_TAGS['report_id'] = 'daily-position-summary';


-- -----------------------------------------------------------------------------
-- Inspect and clear
-- -----------------------------------------------------------------------------
SET QUERY_TAGS;      -- show what is currently set
UNSET QUERY_TAGS;    -- clear for this session


-- =============================================================================
-- A recommended minimum tag set
-- =============================================================================
--
--   team      -- which desk or function is spending
--   purpose   -- adhoc-exploration | scheduled-report | incident | backfill
--   ticket    -- optional, when the work traces to a ticket
--
-- Keep the vocabulary small and fixed. Free-text tags produce a long tail that
-- cannot be grouped, which defeats the point.
--
-- Note: dbt sets its own tags automatically, with keys prefixed `@@`
-- (@@dbt_core_version, @@dbt_databricks_version, and so on). That means dbt
-- traffic is already distinguishable from human queries with no extra work:
--
--   SELECT
--       CASE WHEN query_tags['@@dbt_core_version'] IS NOT NULL THEN 'dbt'
--            WHEN query_tags['purpose'] IS NOT NULL          THEN query_tags['purpose']
--            ELSE 'untagged' END                            AS workload,
--       COUNT(*)                                            AS queries,
--       ROUND(SUM(total_duration_ms) / 60000.0, 1)          AS minutes
--   FROM system.query.history
--   WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
--   GROUP BY ALL ORDER BY minutes DESC;
--
-- =============================================================================
-- Making it stick
-- =============================================================================
--
-- Tags only help if they are actually set. Three ways to get coverage without
-- relying on discipline:
--
--   1. A SQL warehouse per team. Warehouse id is always recorded, so team
--      attribution needs no tags at all. Coarser, but zero-effort and reliable.
--   2. Put the SET statements in a shared notebook template or query snippet.
--   3. For serverless, assign a serverless budget policy per team -- policy
--      tags flow into system.billing.usage.custom_tags automatically, with no
--      user action.
--
-- Option 1 combined with option 3 gives good coverage without asking analysts
-- to remember anything. QUERY_TAGS then adds finer detail where it matters.
