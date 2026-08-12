{{
  config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'trade_id',
    schema = 'silver',
    tags = ['silver']
  )
}}

-- Silver: dbt picks up where SDP handed off.
--
-- This is the boundary that matters for the PoC: SDP owns ingestion
-- (blob -> bronze, with Auto Loader + expectations), dbt owns the
-- transformation layer from bronze onward. Existing dbt models port
-- to this layer largely unchanged -- only the profile/adapter is repointed.
--
-- Incremental merge on trade_id means re-runs are cheap, and unlike the
-- current BashOperator + `dbt run` setup, Unity Catalog derives model-level
-- lineage from the queries themselves.

WITH agriculture AS (
    SELECT
        trade_id,
        trade_date,
        delivery_date,
        product_code,
        hub,
        currency,
        price,
        volume_lots,
        counterparty,
        provider,
        'agriculture' AS desk,
        _source_file,
        _ingested_at
    FROM {{ source('bronze', 'bronze_agriculture_prices') }}

    {% if is_incremental() %}
      WHERE _ingested_at > (SELECT COALESCE(MAX(_ingested_at), '1900-01-01') FROM {{ this }})
    {% endif %}
),

oil AS (
    SELECT
        trade_id,
        trade_date,
        delivery_date,
        product_code,
        hub,
        currency,
        price,
        volume_lots,
        counterparty,
        provider,
        'oil' AS desk,
        _source_file,
        _ingested_at
    FROM {{ source('bronze', 'bronze_oil_prices') }}

    {% if is_incremental() %}
      WHERE _ingested_at > (SELECT COALESCE(MAX(_ingested_at), '1900-01-01') FROM {{ this }})
    {% endif %}
),

combined AS (
    SELECT * FROM agriculture
    UNION ALL
    SELECT * FROM oil
)

SELECT
    trade_id,
    desk,
    trade_date,
    delivery_date,
    product_code,
    hub,
    currency,
    price,
    volume_lots,
    ROUND(price * volume_lots, 2)                        AS notional,
    DATEDIFF(delivery_date, trade_date)                  AS days_to_delivery,
    counterparty,
    provider,
    _source_file,
    _ingested_at
FROM combined
