{{
  config(
    materialized = 'table',
    schema = 'gold',
    tags = ['gold', 'marketplace']
  )
}}

-- The join that makes the Marketplace point concrete: your own traded
-- prices (landed via Airflow -> ADLS -> Auto Loader) sitting next to USDA's
-- published fundamentals for the same crop.
--
-- Business question a trader can now ask, that they could not before:
--   "Are we trading wheat above or below the USDA farm-price projection, and
--    what does the stocks-to-use ratio say about which way that gap moves?"
--
-- Note the units are deliberately NOT reconciled: the mock feed is
-- EUR/lot, USDA is USD/bushel. The ratio column is therefore indexed, not
-- absolute -- an honest demo does not pretend a unit conversion happened.

WITH desk_prices AS (
    SELECT
        product_code,
        YEAR(trade_date)              AS trade_year,
        COUNT(*)                      AS trade_count,
        ROUND(AVG(price), 2)          AS avg_desk_price,
        ROUND(MIN(price), 2)          AS min_desk_price,
        ROUND(MAX(price), 2)          AS max_desk_price,
        SUM(volume_lots)              AS total_volume_lots
    FROM {{ ref('silver_prices_unioned') }}
    WHERE desk = 'agriculture'
    GROUP BY product_code, YEAR(trade_date)
),

usda_signals AS (
    SELECT
        product_code,
        marketing_year,
        MAX(CASE WHEN metric_canonical = 'farm_price'         THEN metric_value END) AS usda_farm_price,
        MAX(CASE WHEN metric = 'Production'                   THEN metric_value END) AS usda_production,
        MAX(CASE WHEN metric = 'Ending stocks'                THEN metric_value END) AS usda_ending_stocks,
        MAX(CASE WHEN metric = 'Stocks-to-use ratio, percent' THEN metric_value END) AS usda_stocks_to_use_pct,
        MAX(CASE WHEN metric = 'Exports'                      THEN metric_value END) AS usda_exports
    FROM {{ ref('silver_usda_fundamentals') }}
    GROUP BY product_code, marketing_year
)

SELECT
    d.product_code,
    d.trade_year,
    u.marketing_year,

    -- First-party book
    d.trade_count,
    d.avg_desk_price,
    d.min_desk_price,
    d.max_desk_price,
    d.total_volume_lots,

    -- USDA published fundamentals (third-party, via Marketplace)
    u.usda_farm_price,
    u.usda_production,
    u.usda_ending_stocks,
    u.usda_stocks_to_use_pct,
    u.usda_exports,

    -- Indexed comparison, not a unit conversion. Values > 1 mean the desk is
    -- trading at a multiple of the USDA projected farm price.
    ROUND(d.avg_desk_price / NULLIF(u.usda_farm_price, 0), 2) AS desk_to_usda_price_index,

    -- A tighter stocks-to-use ratio historically implies upward price pressure.
    CASE
        WHEN u.usda_stocks_to_use_pct < 15 THEN 'tight'
        WHEN u.usda_stocks_to_use_pct < 30 THEN 'balanced'
        ELSE 'ample'
    END                                                       AS supply_condition

FROM desk_prices d
INNER JOIN usda_signals u
    ON d.product_code = u.product_code
   AND u.marketing_year = d.trade_year
