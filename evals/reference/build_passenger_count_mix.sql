-- One row per passenger_count, NULL passenger_count as its own row; pct_of_trips on a 0-100 scale over all
-- 2024 H1 trips. No outlier filter.
SELECT
  passenger_count,
  count(*)                                       AS trip_count,
  avg(total_amount)                              AS avg_total_amount,
  count(*) * 100.0 / sum(count(*)) OVER ()       AS pct_of_trips
FROM databrickslearning.silver.trips
WHERE pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
GROUP BY passenger_count
