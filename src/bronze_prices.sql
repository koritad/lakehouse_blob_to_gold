-- Bronze: Auto Loader ingestion from the UC volume landing zone.
--
-- This is the box that replaces a typical Airflow `Load` task. Auto Loader
-- checkpoints which files it has already seen, so each file is processed once
-- and no directory re-listing is needed. Schema evolution means a provider
-- adding a column does not break the pipeline.
--
-- STREAM is mandatory: `read_files` without STREAM is a batch read that
-- re-scans the whole path on every run.
--
-- Expectations are declared ON THE TABLE, not as a separate validation step.
-- This is the SDP-native replacement for hand-written validation DAGs.

CREATE OR REFRESH STREAMING TABLE bronze_agriculture_prices
(
  -- Cleansing: rows we do not want reaching silver at all.
  CONSTRAINT valid_price        EXPECT (price > 0)              ON VIOLATION DROP ROW,
  CONSTRAINT valid_volume       EXPECT (volume_lots > 0)        ON VIOLATION DROP ROW,

  -- Hard invariant: a trade with no delivery date is malformed. Warn in the
  -- PoC so the run completes and the Data Quality tab populates; switch to
  -- ON VIOLATION FAIL UPDATE to demonstrate atomic rollback.
  CONSTRAINT required_delivery  EXPECT (delivery_date IS NOT NULL),

  -- Soft metric: measured, not blocked. This is the outlier flagging a desk
  -- does today by eye on the weather/price CSVs.
  CONSTRAINT plausible_price    EXPECT (price < 5000),
  CONSTRAINT delivery_after_trade EXPECT (delivery_date >= trade_date)
)
COMMENT 'Raw agriculture desk price feed, as landed. Auto Loader ingestion.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT
  *,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _source_file_modified,
  current_timestamp()              AS _ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/landing/agriculture/',
  format           => 'csv',
  header           => true,
  schemaHints      => 'trade_id STRING, trade_date DATE, delivery_date DATE, product_code STRING, hub STRING, currency STRING, price DOUBLE, volume_lots INT, counterparty STRING, provider STRING',
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);


CREATE OR REFRESH STREAMING TABLE bronze_oil_prices
(
  CONSTRAINT valid_price        EXPECT (price > 0)              ON VIOLATION DROP ROW,
  CONSTRAINT valid_volume       EXPECT (volume_lots > 0)        ON VIOLATION DROP ROW,
  CONSTRAINT required_delivery  EXPECT (delivery_date IS NOT NULL),
  CONSTRAINT plausible_price    EXPECT (price < 5000),
  CONSTRAINT delivery_after_trade EXPECT (delivery_date >= trade_date)
)
COMMENT 'Raw oil desk price feed, as landed. Auto Loader ingestion.'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT
  *,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _source_file_modified,
  current_timestamp()              AS _ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/landing/oil/',
  format           => 'csv',
  header           => true,
  schemaHints      => 'trade_id STRING, trade_date DATE, delivery_date DATE, product_code STRING, hub STRING, currency STRING, price DOUBLE, volume_lots INT, counterparty STRING, provider STRING',
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn   => '_rescued_data'
);
