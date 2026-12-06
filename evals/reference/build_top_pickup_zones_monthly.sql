-- Rework of "top 10 pickup zones per month": the builder's select_sql may only be SELECT ... FROM src [GROUP BY]
-- [ORDER BY] (no HAVING / QUALIFY / LIMIT), so the output keeps EVERY zone with its rank inside the month and
-- analysts filter zone_rank <= 10 downstream. RANK(): ties share a rank. NULL pickup_zone is its own group.
SELECT
  CAST(date_trunc('MONTH', pickup_date) AS DATE)  AS pickup_month,
  pickup_zone,
  count(*)                                        AS trip_count,
  rank() OVER (PARTITION BY CAST(date_trunc('MONTH', pickup_date) AS DATE) ORDER BY count(*) DESC) AS zone_rank
FROM databrickslearning.silver.trips
WHERE pickup_date BETWEEN DATE'2024-01-01' AND DATE'2024-06-30'
GROUP BY CAST(date_trunc('MONTH', pickup_date) AS DATE), pickup_zone
