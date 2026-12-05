-- Gold (prod only): monthly revenue and tips by vendor.
CREATE OR REFRESH MATERIALIZED VIEW ${gold}.monthly_revenue_by_vendor
COMMENT 'One row per month and vendor_id: trip count, fare revenue, tips and average tip amount, from silver.trips.'
AS SELECT
  date_trunc('MONTH', pickup_ts)  AS month,
  vendor_id,
  COUNT(*)                        AS trip_count,
  ROUND(SUM(fare_amount), 2)      AS fare_revenue,
  ROUND(SUM(tip_amount), 2)       AS tip_total,
  ROUND(AVG(tip_amount), 3)       AS avg_tip_amount
FROM ${silver}.trips
GROUP BY date_trunc('MONTH', pickup_ts), vendor_id;
