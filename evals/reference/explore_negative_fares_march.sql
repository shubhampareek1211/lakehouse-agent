-- silver.trips DROPS negative fares (expectation non_negative_fare), so the answer must come from bronze.
-- "March 2024 trips" = pickup timestamp in March 2024 (bronze keeps the raw TLC column names).
-- Every numeric column is a number the answer must state (the share may be written as a percentage).
SELECT
  count_if(fare_amount < 0)             AS negative_fare_trips,
  count_if(fare_amount < 0) / count(*)  AS negative_fare_share
FROM databrickslearning.bronze.yellow_trips
WHERE tpep_pickup_datetime >= TIMESTAMP'2024-03-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP'2024-04-01 00:00:00'
