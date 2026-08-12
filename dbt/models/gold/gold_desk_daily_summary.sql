{{
  config(
    materialized = 'table',
    schema = 'gold',
    tags = ['gold']
  )
}}

-- Gold: the serving layer for Power BI, Genie and Databricks One.
--
-- Dimensions are deliberately preserved (desk, product, hub, currency) rather
-- than aggregated away -- anything a trader might filter on in a dashboard or
-- ask Genie about needs to still be a column here.

SELECT
    trade_date,
    desk,
    product_code,
    hub,
    currency,

    COUNT(*)                                  AS trade_count,
    SUM(volume_lots)                          AS total_volume_lots,
    SUM(notional)                             AS total_notional,

    ROUND(AVG(price), 2)                      AS avg_price,
    MIN(price)                                AS min_price,
    MAX(price)                                AS max_price,
    ROUND(STDDEV(price), 4)                   AS price_stddev,

    ROUND(AVG(days_to_delivery), 1)           AS avg_days_to_delivery,
    COUNT(DISTINCT counterparty)              AS counterparty_count,

    MAX(_ingested_at)                         AS last_ingested_at

FROM {{ ref('silver_prices_unioned') }}
GROUP BY
    trade_date,
    desk,
    product_code,
    hub,
    currency
