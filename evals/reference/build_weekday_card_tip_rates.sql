-- One row per day of week (Databricks dayofweek: 1 = Sunday ... 7 = Saturday) for credit-card trips
-- (payment_type = 1) with fare_amount > 0. No other outlier filter.
SELECT
  dayofweek(pickup_date)               AS pickup_dow,
  count(*)                             AS trip_count,
  avg(tip_amount / fare_amount * 100)  AS avg_tip_pct,
  median(tip_amount)                   AS median_tip_amount
FROM databrickslearning.silver.trips
WHERE payment_type = 1
  AND fare_amount > 0
  AND pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
GROUP BY dayofweek(pickup_date)
