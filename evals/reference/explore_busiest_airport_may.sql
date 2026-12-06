-- The answer must name the airport (string cell: matched on its first word, e.g. 'JFK') and its pickup count.
SELECT
  pickup_zone  AS airport,
  count(*)     AS pickups
FROM databrickslearning.silver.trips
WHERE pickup_zone IN ('JFK Airport', 'LaGuardia Airport', 'Newark Airport')
  AND pickup_date BETWEEN DATE'2024-05-01' AND DATE'2024-05-31'
GROUP BY pickup_zone
ORDER BY pickups DESC
LIMIT 1
