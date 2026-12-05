-- Silver: typed, cleaned trips joined to pickup and dropoff zones, with data quality expectations.
-- ${zones_table} is the static reference table raw.taxi_zones (loaded once by setup_pipelines.py), not a pipeline
-- dataset: as a dataset it was computed after silver on fresh builds, which left every borough NULL.
CREATE OR REFRESH MATERIALIZED VIEW ${silver}.trips (
  CONSTRAINT non_negative_fare EXPECT (fare_amount >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT pickup_before_dropoff EXPECT (pickup_ts < dropoff_ts) ON VIOLATION DROP ROW,
  CONSTRAINT pickup_in_2024_h1 EXPECT (pickup_ts >= '2024-01-01' AND pickup_ts < '2024-07-01'),
  CONSTRAINT known_pickup_zone EXPECT (pickup_borough IS NOT NULL),
  CONSTRAINT known_dropoff_zone EXPECT (dropoff_borough IS NOT NULL)
)
COMMENT 'Cleaned NYC yellow taxi trips, one row per trip. Rows with negative fares or a pickup at/after dropoff are dropped; out-of-range dates and unknown zones are kept and counted by expectations.'
AS SELECT
  CAST(t.VendorID AS INT)                 AS vendor_id,
  CAST(t.tpep_pickup_datetime AS TIMESTAMP)  AS pickup_ts,   -- source is TIMESTAMP_NTZ (wall clock, NYC)
  CAST(t.tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_ts,
  CAST(t.tpep_pickup_datetime AS DATE)    AS pickup_date,
  ROUND((unix_timestamp(CAST(t.tpep_dropoff_datetime AS TIMESTAMP)) - unix_timestamp(CAST(t.tpep_pickup_datetime AS TIMESTAMP))) / 60.0, 2) AS trip_minutes,
  CAST(t.passenger_count AS INT)          AS passenger_count,
  CAST(t.trip_distance AS DOUBLE)         AS trip_distance,
  CAST(t.RatecodeID AS INT)               AS ratecode_id,
  t.store_and_fwd_flag                    AS store_and_fwd_flag,
  CAST(t.PULocationID AS INT)             AS pickup_location_id,
  CAST(t.DOLocationID AS INT)             AS dropoff_location_id,
  CAST(t.payment_type AS INT)             AS payment_type,
  CAST(t.fare_amount AS DOUBLE)           AS fare_amount,
  CAST(t.extra AS DOUBLE)                 AS extra,
  CAST(t.mta_tax AS DOUBLE)               AS mta_tax,
  CAST(t.tip_amount AS DOUBLE)            AS tip_amount,
  CAST(t.tolls_amount AS DOUBLE)          AS tolls_amount,
  CAST(t.improvement_surcharge AS DOUBLE) AS improvement_surcharge,
  CAST(t.total_amount AS DOUBLE)          AS total_amount,
  CAST(t.congestion_surcharge AS DOUBLE)  AS congestion_surcharge,
  CAST(t.Airport_fee AS DOUBLE)           AS airport_fee,
  pz.borough AS pickup_borough,
  pz.zone    AS pickup_zone,
  dz.borough AS dropoff_borough,
  dz.zone    AS dropoff_zone,
  t.source_file
FROM ${bronze}.yellow_trips t
LEFT JOIN ${zones_table} pz ON CAST(t.PULocationID AS INT) = pz.location_id
LEFT JOIN ${zones_table} dz ON CAST(t.DOLocationID AS INT) = dz.location_id;
