-- Include orphan receipts in this audit. Compare after each batch and replay.
SELECT reconciliation_status, COUNT_BIG(*) AS fact_rows,
       SUM(expected_total) AS expected_total, SUM(paid_total) AS paid_total
FROM dbo.fact_order_reconciliation
GROUP BY reconciliation_status;

SELECT purchase_year, purchase_month, SUM(total_expected_total) AS gmv,
       SUM(total_paid_total) AS paid_amount, SUM(total_orders) AS total_orders
FROM dbo.agg_state_monthly_kpis
GROUP BY purchase_year, purchase_month
ORDER BY purchase_year, purchase_month;

SELECT purchase_year, purchase_month, customer_state, total_orders,
       total_expected_total AS gmv, total_paid_total, unique_customers,
       mismatch_rate_pct, late_delivery_rate_pct
FROM dbo.agg_state_monthly_kpis
ORDER BY purchase_year, purchase_month, customer_state;

-- Recount at the requested grain. Monthly distinct counts are not additive.
SELECT COUNT(DISTINCT customer_unique_id) AS distinct_customers
FROM dbo.fact_order_reconciliation
WHERE reconciliation_status <> 'ORPHAN_PAYMENT';

SELECT order_id, customer_state, order_estimated_delivery_date,
       order_delivered_customer_date, delivery_delay_days
FROM dbo.fact_order_reconciliation
WHERE is_late_delivery = 1
ORDER BY delivery_delay_days DESC, order_id;

SELECT payment_type, transaction_count, total_payment_value
FROM dbo.payment_method_breakdown
ORDER BY total_payment_value DESC;
