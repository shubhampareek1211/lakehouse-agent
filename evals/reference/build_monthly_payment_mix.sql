-- One row per month (first day, DATE) and payment_type; payment_type 0 kept; no outlier filter.
SELECT
  CAST(date_trunc('MONTH', pickup_date) AS DATE)  AS pickup_month,
  payment_type,
  count(*)                                        AS trip_count,
  sum(fare_amount)                                AS total_fare,
  avg(tip_amount)                                 AS avg_tip_amount
FROM databrickslearning.silver.trips
WHERE pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
GROUP BY CAST(date_trunc('MONTH', pickup_date) AS DATE), payment_type
