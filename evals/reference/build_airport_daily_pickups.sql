-- One row per pickup_date and airport (pickup zone name). Fares <= 0 excluded (and NULL fares, as any WHERE does);
-- NULL passenger_count kept; no other outlier filter. Pickup dates limited to 2024 H1 (silver has stray dates).
SELECT
  pickup_date,
  pickup_zone                          AS airport,
  count(*)                             AS trip_count,
  median(fare_amount)                  AS median_fare,
  avg(tip_amount / fare_amount * 100)  AS avg_tip_pct
FROM databrickslearning.silver.trips
WHERE pickup_zone IN ('JFK Airport', 'LaGuardia Airport', 'Newark Airport')
  AND fare_amount > 0
  AND pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
GROUP BY pickup_date, pickup_zone
