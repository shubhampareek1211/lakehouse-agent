-- Outlier policy (stated in the question): trip_distance > 100 miles left out as data errors.
SELECT
  avg(trip_distance)  AS avg_trip_distance_miles
FROM databrickslearning.silver.trips
WHERE pickup_borough = 'Manhattan'
  AND pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-01-31'
  AND trip_distance <= 100
