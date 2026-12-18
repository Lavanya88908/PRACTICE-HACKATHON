-- Run each SELECT separately. Compare the January 2018 row with the second result.
SELECT purchase_year, purchase_month, COUNT_BIG(*) AS orders,
       SUM(expected_total) AS gmv, SUM(paid_total) AS paid_total,
       COUNT(DISTINCT customer_unique_id) AS buyers
FROM OPENROWSET(
    BULK 'https://<account>.dfs.core.windows.net/gold/fact_order_reconciliation/purchase_year=*/purchase_month=*/data.parquet',
    FORMAT = 'PARQUET'
) AS f
WHERE reconciliation_status <> 'ORPHAN_PAYMENT'
GROUP BY purchase_year, purchase_month;
GO

SELECT purchase_year, purchase_month, COUNT_BIG(*) AS orders,
       SUM(expected_total) AS gmv, SUM(paid_total) AS paid_total,
       COUNT(DISTINCT customer_unique_id) AS buyers
FROM OPENROWSET(
    BULK 'https://<account>.dfs.core.windows.net/gold/fact_order_reconciliation/purchase_year=*/purchase_month=*/data.parquet',
    FORMAT = 'PARQUET'
) AS f
WHERE reconciliation_status <> 'ORPHAN_PAYMENT'
  AND f.filepath(1) = N'2018' AND f.filepath(2) = N'01'
GROUP BY purchase_year, purchase_month;
