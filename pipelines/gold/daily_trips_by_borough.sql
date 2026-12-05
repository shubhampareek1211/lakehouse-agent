-- Gold (prod only): daily trip volume and revenue by pickup borough.
CREATE OR REFRESH MATERIALIZED VIEW ${gold}.daily_trips_by_borough
COMMENT 'One row per pickup_date and pickup_borough: trip count, total revenue and average distance, from silver.trips.'
AS SELECT
  pickup_date,
  pickup_borough,
  COUNT(*)                     AS trip_count,
  ROUND(SUM(total_amount), 2)  AS total_revenue,
  ROUND(AVG(trip_distance), 3) AS avg_trip_distance
FROM ${silver}.trips
GROUP BY pickup_date, pickup_borough;
