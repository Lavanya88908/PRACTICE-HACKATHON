-- Select the chronosledger database on Built-in. Replace <account> throughout.
-- Uses Microsoft Entra pass-through. Adjust container names if configured differently.
CREATE OR ALTER VIEW dbo.fact_order_reconciliation AS
SELECT f.*
FROM OPENROWSET(
    BULK 'https://<account>.dfs.core.windows.net/gold/fact_order_reconciliation/purchase_year=*/purchase_month=*/data.parquet',
    FORMAT = 'PARQUET'
) AS f;
GO

CREATE OR ALTER VIEW dbo.agg_state_monthly_kpis AS
SELECT k.*
FROM OPENROWSET(
    BULK 'https://<account>.dfs.core.windows.net/gold/agg_state_monthly_kpis/purchase_year=*/purchase_month=*/data.parquet',
    FORMAT = 'PARQUET'
) AS k;
GO

CREATE OR ALTER VIEW dbo.payment_method_breakdown AS
SELECT p.payment_type, COUNT_BIG(*) AS transaction_count,
       CAST(SUM(p.payment_value) AS decimal(18,2)) AS total_payment_value
FROM OPENROWSET(
    BULK 'https://<account>.dfs.core.windows.net/silver/order_payments/year=*/month=*/data.parquet',
    FORMAT = 'PARQUET'
) AS p
GROUP BY p.payment_type;
GO
