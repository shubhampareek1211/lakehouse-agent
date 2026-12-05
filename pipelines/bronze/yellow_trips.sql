-- Bronze: raw NYC TLC yellow-taxi trips, ingested incrementally with Auto Loader.
-- ${bronze} / ${source_path} come from the pipeline configuration (prod: bronze + raw.tlc; dev: sandbox + raw_dev).
CREATE OR REFRESH STREAMING TABLE ${bronze}.yellow_trips
COMMENT 'Raw NYC TLC yellow taxi trips (one row per trip record), ingested with Auto Loader. New columns are added automatically; values that do not fit the schema land in _rescued_data. source_file records the landed file.'
-- The TLC Parquet timestamps are TIMESTAMP_NTZ (NYC wall clock). Bronze keeps them raw, which needs this Delta
-- feature; silver casts them to TIMESTAMP.
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')
AS SELECT
  *,
  _metadata.file_name AS source_file,
  _metadata.file_modification_time AS source_file_ts
FROM STREAM read_files(
  '${source_path}',
  format => 'parquet',
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn => '_rescued_data'
);
