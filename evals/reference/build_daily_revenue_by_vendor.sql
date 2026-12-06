-- One row per pickup_date and vendor_id. Outlier policy (stated in the request): trip_distance > 100 miles excluded;
-- zero-distance trips kept. (trip_distance <= 100 also drops NULL distances; validation checks there are none.)
SELECT
  pickup_date,
  vendor_id,
  count(*)            AS trip_count,
  sum(total_amount)   AS total_revenue,
  avg(trip_distance)  AS avg_trip_distance
FROM databrickslearning.silver.trips
WHERE pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
  AND trip_distance <= 100
GROUP BY pickup_date, vendor_id
