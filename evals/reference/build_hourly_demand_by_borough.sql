-- One row per hour of day (0-23) and pickup borough. Outlier policy (stated in the request): trips with
-- trip_minutes <= 0 or > 300 are excluded everywhere. 'Unknown' / 'N/A' / NULL boroughs stay as their own groups.
SELECT
  hour(pickup_ts)        AS pickup_hour,
  pickup_borough,
  count(*)               AS trip_count,
  avg(trip_minutes)      AS avg_trip_minutes
FROM databrickslearning.silver.trips
WHERE pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
  AND trip_minutes > 0
  AND trip_minutes <= 300
GROUP BY hour(pickup_ts), pickup_borough
