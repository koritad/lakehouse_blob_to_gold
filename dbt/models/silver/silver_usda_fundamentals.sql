{{
  config(
    materialized = 'table',
    schema = 'silver',
    tags = ['silver', 'marketplace']
  )
}}

-- Databricks Marketplace: USDA Long Term Agricultural Projection
-- (John Snow Labs, free instant-access Delta Share).
--
-- Why this matters: a firm with hundreds of data providers typically builds an
-- extract DAG per feed. A Marketplace share arrives as a governed catalog with
-- NO pipeline at all -- no DAG, no credentials, no copy. This model is the
-- proof: third-party data joined to their own desk data, in one lineage graph.
--
-- The source tables are in USDA's published wide format (one row per metric,
-- one column per marketing year). This model unpivots them into a long,
-- queryable grain: product x metric x marketing_year -> value.

{% set crops = [
    ('WHEAT',   'us_wheat_long_term_projections_2021_to_2033'),
    ('CORN',    'us_corn_long_term_projections_2021_to_2033'),
    ('BARLEY',  'us_barley_long_term_projections_2021_to_2033'),
    ('SOYBEAN', 'us_soybean_and_products_long_term_projections_2020_to_2032')
] %}

{% set years = [
    ('2026_To_2027', 2026), ('2027_To_2028', 2027), ('2028_To_2029', 2028),
    ('2029_To_2030', 2029), ('2030_To_2031', 2030), ('2031_To_2032', 2031)
] %}

WITH unpivoted AS (
{% for product_code, tbl in crops %}
  {% for col_suffix, yr in years %}
    SELECT
        '{{ product_code }}'          AS product_code,
        TRIM(Item)                    AS metric,
        {{ yr }}                      AS marketing_year,
        Year_{{ col_suffix }}         AS metric_value
    FROM {{ source('usda', tbl) }}
    WHERE Year_{{ col_suffix }} IS NOT NULL
      -- USDA uses unindented rows as section headers with null values; the
      -- IS NOT NULL above already removes them.
    {% if not (loop.last and product_code == 'SOYBEAN') %}UNION ALL{% endif %}
  {% endfor %}
{% endfor %}
)

SELECT
    product_code,
    metric,
    marketing_year,
    metric_value,
    -- Flag the handful of metrics that are actually tradeable signals, so
    -- downstream models can filter without hardcoding USDA's label strings.
    -- USDA is not consistent across crop tables: wheat/corn/barley label the
    -- farm price 'Farm price', soybean uses 'Soybean price, farm'. Normalising
    -- here rather than downstream keeps the gold join simple. This kind of
    -- per-provider label drift is exactly what a dbt test catches -- the
    -- not_null test on usda_farm_price failed until this was handled.
    CASE
        WHEN metric IN ('Farm price', 'Soybean price, farm') THEN 'price'
        WHEN metric = 'Production'                    THEN 'supply'
        WHEN metric = 'Ending stocks'                 THEN 'supply'
        WHEN metric = 'Stocks-to-use ratio, percent'  THEN 'balance'
        WHEN metric = 'Exports'                       THEN 'demand'
        WHEN metric = 'Total use'                     THEN 'demand'
        ELSE 'other'
    END                                               AS metric_class,

    -- Canonical metric name, so downstream models never see the label drift.
    CASE
        WHEN metric IN ('Farm price', 'Soybean price, farm') THEN 'farm_price'
        ELSE metric
    END                                               AS metric_canonical
FROM unpivoted
