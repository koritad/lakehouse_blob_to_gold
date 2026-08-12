-- =============================================================================
-- Cost attribution and auditability
-- =============================================================================
--
-- Every query here runs against Unity Catalog system tables. Nothing extra is
-- installed; you only need SELECT on the relevant system schemas:
--
--   GRANT USE CATALOG  ON CATALOG system         TO `data_platform_admins`;
--   GRANT USE SCHEMA   ON SCHEMA  system.billing TO `data_platform_admins`;
--   GRANT SELECT       ON SCHEMA  system.billing TO `data_platform_admins`;
--   -- repeat for system.query, system.access, system.lakeflow
--
-- Two distinct tagging mechanisms are involved. They are easy to conflate:
--
--   1. RESOURCE tags  -- set on the job/pipeline in the bundle. Land in
--      system.billing.usage.custom_tags. Attribute *scheduled* workloads.
--
--   2. QUERY tags     -- set per session with SET QUERY_TAGS. Land in
--      system.query.history.query_tags. Attribute *ad-hoc* SQL.
--
-- Caveat worth knowing: for serverless compute, resource tags alone do not
-- attribute DBUs. Assign a serverless budget policy to the job/pipeline
-- (budget_policy_id) and its tags flow into custom_tags instead.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. Spend by project, last 30 days
--    Requires the bundle's resource tags (or a budget policy on serverless).
-- -----------------------------------------------------------------------------
SELECT
    u.custom_tags.project                       AS project,
    u.custom_tags.layer                         AS layer,
    u.custom_tags.environment                   AS environment,
    u.sku_name,
    ROUND(SUM(u.usage_quantity), 2)             AS dbus,
    ROUND(SUM(u.usage_quantity * lp.pricing.effective_list.default), 2) AS list_cost
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices lp
       ON u.sku_name = lp.sku_name
      AND u.usage_end_time >= lp.price_start_time
      AND (lp.price_end_time IS NULL OR u.usage_end_time < lp.price_end_time)
WHERE u.usage_date >= DATEADD(DAY, -30, CURRENT_DATE())
  AND u.custom_tags.project IS NOT NULL
GROUP BY ALL
ORDER BY list_cost DESC;


-- -----------------------------------------------------------------------------
-- 2. Untagged spend -- the governance gap
--    Run this first. Anything here cannot be attributed to a team or project,
--    and is where a FinOps effort should start.
-- -----------------------------------------------------------------------------
SELECT
    u.sku_name,
    u.usage_metadata.job_id,
    u.usage_metadata.dlt_pipeline_id,
    u.usage_metadata.warehouse_id,
    ROUND(SUM(u.usage_quantity), 2)             AS dbus
FROM system.billing.usage u
WHERE u.usage_date >= DATEADD(DAY, -30, CURRENT_DATE())
  AND (u.custom_tags IS NULL OR u.custom_tags.project IS NULL)
GROUP BY ALL
ORDER BY dbus DESC
LIMIT 50;


-- -----------------------------------------------------------------------------
-- 3. This pipeline's own cost, by SKU
--    Replace the ids, or filter on custom_tags.project instead.
-- -----------------------------------------------------------------------------
SELECT
    u.sku_name,
    ROUND(SUM(u.usage_quantity), 3)             AS dbus,
    MIN(u.usage_start_time)                     AS first_seen,
    MAX(u.usage_end_time)                       AS last_seen
FROM system.billing.usage u
WHERE u.usage_date >= DATEADD(DAY, -7, CURRENT_DATE())
  AND (u.usage_metadata.job_id          = :job_id
    OR u.usage_metadata.dlt_pipeline_id = :pipeline_id)
GROUP BY ALL
ORDER BY dbus DESC;


-- -----------------------------------------------------------------------------
-- 4. Ad-hoc SQL: who is running the expensive queries?
--    This is the "find the heavy queriers" question. No tags required --
--    executed_by is always populated.
-- -----------------------------------------------------------------------------
SELECT
    executed_by,
    COUNT(*)                                     AS query_count,
    ROUND(SUM(total_duration_ms) / 1000.0 / 60, 1) AS total_minutes,
    ROUND(AVG(total_duration_ms) / 1000.0, 1)      AS avg_seconds,
    ROUND(SUM(read_bytes) / POW(1024, 4), 3)       AS tb_read,
    SUM(CASE WHEN from_result_cache THEN 1 ELSE 0 END) AS served_from_cache
FROM system.query.history
WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
  AND statement_type = 'SELECT'
GROUP BY executed_by
ORDER BY total_minutes DESC
LIMIT 25;


-- -----------------------------------------------------------------------------
-- 5. Ad-hoc SQL attributed by QUERY TAG
--    Only populated for sessions that ran SET QUERY_TAGS (see sql/query_tags.sql).
--    Note dbt sets its own tags automatically (keys prefixed @@).
-- -----------------------------------------------------------------------------
SELECT
    query_tags['team']              AS team,
    query_tags['purpose']           AS purpose,
    query_tags['ticket']            AS ticket,
    COUNT(*)                        AS query_count,
    ROUND(SUM(total_duration_ms) / 1000.0 / 60, 1) AS total_minutes,
    ROUND(SUM(read_bytes) / POW(1024, 3), 2)       AS gb_read
FROM system.query.history
WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
  AND query_tags IS NOT NULL
  AND size(query_tags) > 0
GROUP BY ALL
ORDER BY total_minutes DESC;


-- -----------------------------------------------------------------------------
-- 6. The 20 most expensive individual queries
--    statement_text makes this auditable -- you can see exactly what ran.
-- -----------------------------------------------------------------------------
SELECT
    start_time,
    executed_by,
    query_tags['team']                          AS team,
    ROUND(total_duration_ms / 1000.0, 1)        AS seconds,
    ROUND(read_bytes / POW(1024, 3), 2)         AS gb_read,
    read_rows,
    from_result_cache,
    client_application,
    LEFT(REGEXP_REPLACE(statement_text, '\\s+', ' '), 160) AS statement_preview
FROM system.query.history
WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
  AND execution_status = 'FINISHED'
ORDER BY total_duration_ms DESC
LIMIT 20;


-- -----------------------------------------------------------------------------
-- 7. Failed queries -- an auditability signal, not just a cost one
--    A spike here usually means a permission problem or a broken dashboard.
-- -----------------------------------------------------------------------------
SELECT
    DATE(start_time)                            AS day,
    executed_by,
    execution_status,
    COUNT(*)                                    AS failures,
    LEFT(MAX(error_message), 120)               AS example_error
FROM system.query.history
WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
  AND execution_status <> 'FINISHED'
GROUP BY ALL
ORDER BY failures DESC
LIMIT 25;


-- -----------------------------------------------------------------------------
-- 8. AUDIT: who accessed which table, and how
--    The "who queried this table in the last 30 days" question, answerable
--    without exporting anything.
-- -----------------------------------------------------------------------------
SELECT
    event_date,
    user_identity.email                         AS user,
    action_name,
    request_params.full_name_arg                AS securable,
    source_ip_address
FROM system.access.audit
WHERE event_date >= DATEADD(DAY, -30, CURRENT_DATE())
  AND service_name = 'unityCatalog'
  AND action_name IN ('getTable', 'generateTemporaryTableCredential')
  AND request_params.full_name_arg LIKE :catalog_pattern   -- e.g. 'my_catalog.gold.%'
ORDER BY event_date DESC
LIMIT 100;


-- -----------------------------------------------------------------------------
-- 9. AUDIT: permission changes
--    Every GRANT/REVOKE, with who made it. Answers "who gave them access?"
-- -----------------------------------------------------------------------------
SELECT
    event_time,
    user_identity.email                         AS changed_by,
    action_name,
    request_params
FROM system.access.audit
WHERE event_date >= DATEADD(DAY, -90, CURRENT_DATE())
  AND service_name = 'unityCatalog'
  AND (action_name LIKE '%Permission%' OR action_name LIKE '%privilege%')
ORDER BY event_time DESC
LIMIT 100;


-- -----------------------------------------------------------------------------
-- 10. Pipeline reliability -- did anything silently stop?
-- -----------------------------------------------------------------------------
SELECT
    j.name                                      AS job_name,
    DATE(r.period_start_time)                   AS day,
    COUNT(*)                                    AS runs,
    SUM(CASE WHEN r.result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) AS succeeded,
    SUM(CASE WHEN r.result_state <> 'SUCCEEDED' THEN 1 ELSE 0 END) AS failed,
    ROUND(AVG(TIMESTAMPDIFF(SECOND, r.period_start_time, r.period_end_time)), 0) AS avg_seconds
FROM system.lakeflow.job_run_timeline r
JOIN system.lakeflow.jobs j
  ON r.job_id = j.job_id
 AND r.workspace_id = j.workspace_id
WHERE r.period_start_time >= DATEADD(DAY, -14, CURRENT_TIMESTAMP())
GROUP BY ALL
ORDER BY failed DESC, day DESC
LIMIT 50;
