-- Bronze: TLC taxi zone lookup (265 zones), from the CSV in the volume.
CREATE OR REFRESH MATERIALIZED VIEW ${bronze}.taxi_zones
COMMENT 'NYC TLC taxi zone lookup: one row per location_id with its borough, zone name and service zone.'
AS SELECT
  CAST(LocationID AS INT) AS location_id,
  Borough AS borough,
  Zone AS zone,
  service_zone
FROM read_files('${zones_path}', format => 'csv', header => true);
