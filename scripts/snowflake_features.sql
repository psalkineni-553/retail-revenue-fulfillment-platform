-- Run in the project-owning role after a successful Snowflake dbt build.
USE DATABASE RETAIL_DEV;
USE WAREHOUSE RETAIL_WH;

-- Preserve a warehouse-native snapshot for recovery/comparison.
-- dbt Snowflake tables are transient by default; match that type.
CREATE OR REPLACE TRANSIENT TABLE ANALYTICS.FCT_ORDERS_CLONE_DEMO
  CLONE ANALYTICS.FCT_ORDERS;

SELECT 'original' AS dataset, COUNT(*) AS orders,
  SUM(net_receipts_cents) AS net_receipts_cents
FROM ANALYTICS.FCT_ORDERS
UNION ALL
SELECT 'zero_copy_clone', COUNT(*), SUM(net_receipts_cents)
FROM ANALYTICS.FCT_ORDERS_CLONE_DEMO;

-- Inspect actual pipeline work without selecting unrelated account activity.
SELECT query_type, execution_status, total_elapsed_time,
  bytes_scanned, rows_produced, query_tag
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE(
  WAREHOUSE_NAME => 'RETAIL_WH', RESULT_LIMIT => 100))
WHERE query_tag = 'retail-portfolio'
ORDER BY start_time DESC;
