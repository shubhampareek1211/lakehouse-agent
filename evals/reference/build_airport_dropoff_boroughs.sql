-- One row per pickup airport (zone name) and dropoff borough. Outlier policy: trip_distance > 100 excluded.
-- Trips to Newark (dropoff_borough 'EWR') and NULL dropoff boroughs are kept.
SELECT
  pickup_zone          AS airport,
  dropoff_borough,
  count(*)             AS trip_count,
  avg(fare_amount)     AS avg_fare,
  avg(trip_distance)   AS avg_trip_distance
FROM databrickslearning.silver.trips
WHERE pickup_zone IN ('JFK Airport', 'LaGuardia Airport', 'Newark Airport')
  AND pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
  AND trip_distance <= 100
GROUP BY pickup_zone, dropoff_borough
