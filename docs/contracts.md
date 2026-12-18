# ChronosLedger contracts v1

## Interfaces

| Operation | Input | Output |
| --- | --- | --- |
| generate_batches | Raw directory, integer seed | Two local batches and row counts |
| upload_batch | Batch directory, batch_id, fresh run_id | Bronze manifest URL |
| process_batch | Queued Event Grid BlobCreated event | Audit record after Silver and Gold succeed |
| process_silver | Manifest, storage client | SilverResult |
| process_gold | SilverResult, storage client | GoldResult |

Both results include batch_id and run_id strings. SilverResult includes
affected_order_ids (unique strings), affected_partitions (year/month pairs),
silver_paths (entity to path list) and integer rows_received, rows_inserted,
rows_updated, duplicates_removed and rows_quarantined. GoldResult includes
fact_rows, kpi_rows, counts by status, decimal expected_total and paid_total
and affected_partitions. Audit both sets of metrics, UTC start and end,
duration_seconds, status and failure details.

## Batch manifest

Upload immutable CSVs first and manifest.json last. Filter events to Bronze
manifest creation. Read data.url from the event and verify the configured
account and container. File paths are relative to the manifest directory.
Reject absolute paths, parent traversal and unsupported versions. Count
records excluding headers. Example for a small delayed-payment batch:

```json
{
  "schema_version": 1,
  "batch_id": "batch_002",
  "run_id": "run_001",
  "created_at": "2026-12-18T09:00:00Z",
  "files": [
    {"entity": "order_payments", "path": "payments.csv", "expected_rows": 2}
  ]
}
```

Batch 1 includes all orders, items and customers plus 90% of payment rows.
Batch 2 includes remaining payments plus 5% replay, about 1% synthetic
orphans and about 2% invalid copies relative to the delayed payment count.
Allow multiple files per entity. Replays preserve batch_id and natural keys
with a fresh run_id. Retry unreadable files, row-count failures or malformed
messages, then route to the poison queue. Quarantine individual bad rows.

## Inputs

UTF-8 CSV with headers. Files follow `olist_<entity>_dataset.csv`.
IDs, ZIP prefixes and unmarked fields are strings. I means integer, M means
decimal(18,2), T means source-local timestamp and ? means nullable.

| Entity | Natural key | Other columns |
| --- | --- | --- |
| orders | order_id | customer_id, order_status, order_purchase_timestamp T, order_approved_at T?, order_delivered_carrier_date T?, order_delivered_customer_date T?, order_estimated_delivery_date T |
| order_items | order_id + order_item_id I | product_id, seller_id, shipping_limit_date T, price M, freight_value M |
| order_payments | order_id + payment_sequential I | payment_type, payment_installments I, payment_value M |
| customers | customer_id | customer_unique_id, customer_zip_code_prefix, customer_city, customer_state |

Silver retains typed source columns and exposes year and month from paths.
Reject missing keys, malformed dates, missing required dates or amounts,
negative price or freight and nonpositive payment_value. Preserve valid
payment-only order IDs. Deduplicate across and within runs by natural key.
Resolve purchase dates for items and payments by order_id and for customers
by customer_id. Count buyers by customer_unique_id.

## Output schemas

- Quarantine stores batch_id, run_id, entity_name, source_file, source_row_number I,
  raw_record (JSON string), error_reason and quarantined_at (UTC timestamp).
- fact_order_reconciliation has one row per order_id in the union of orders
  and valid payments. Fields are order_id, customer_id?, customer_unique_id?,
  customer_state?, customer_city?, order_status?, order_purchase_timestamp T?,
  order_delivered_customer_date T?, order_estimated_delivery_date T?,
  expected_total M, paid_total M, amount_difference M, reconciliation_status,
  is_late_delivery (nullable boolean), delivery_delay_days I?,
  last_updated_batch, updated_at (UTC timestamp), purchase_year I and purchase_month I.
- agg_state_monthly_kpis key is purchase_year I, purchase_month I, customer_state.
  Measures are total_orders I, total_expected_total M, total_paid_total M,
  unique_customers I, mismatch_rate_pct decimal(7,4) and late_delivery_rate_pct
  nullable decimal(7,4). Exclude orphans. Divide mismatches by orders and late
  deliveries by delivered orders. Multiply by 100 and return null for a zero denominator.
- SQL payment breakdown groups Silver payments by payment_type and returns
  transaction_count I and total_payment_value M.

Aggregate items (price plus freight_value) and payments (payment_value)
separately per order before joining. Default missing sums to zero. Difference
is expected minus paid. Apply status precedence in this order:

1. ORPHAN_PAYMENT when the order is absent.
2. UNPAID_PENDING when paid_total is zero.
3. MATCHED when absolute difference is at most 0.01.
4. AMOUNT_MISMATCH otherwise.

Compare actual and estimated delivery timestamps. Clamp calendar days late
to zero for early delivery. Both SLA fields are null for undelivered orders.

## Storage layout

Use forward slashes in blob names on every OS. First segments denote default
containers. YYYY is four digits and MM is 01 through 12. Reserve 0000 and 00
for unknown purchase dates including orphan payments. Expose partition
values as integers in SQL.

```text
bronze/<batch_id>/<run_id>/<file>.csv
bronze/<batch_id>/<run_id>/manifest.json
silver/<entity>/year=YYYY/month=MM/data.parquet
gold/<table>/purchase_year=YYYY/purchase_month=MM/data.parquet
quarantine/<entity>/<batch_id>/<run_id>/rows.parquet
control/batch_audit/<batch_id>/<run_id>.json
control/order_partition_index/data.parquet
```

Serialize writers. Persist affected IDs and partitions before replacing
Silver so retries can resume Gold. Recompute affected orders from full
Silver history and refresh affected monthly KPIs. Replace partitions without
appending duplicate facts. Mark completion only after both layers succeed.
Repeated events for a completed run are safe to skip.

## Configuration

Use defaults from .env.example. Configure Azure app settings separately.

| Variables | Meaning |
| --- | --- |
| RAW_DATA_DIR, BATCH_DIR, BATCH_SEED | Repository-relative input and batch folders, deterministic sampling seed |
| AZURE_SUBSCRIPTION_ID, AZURE_RESOURCE_GROUP, AZURE_LOCATION | Deployment target |
| AZURE_STORAGE_ACCOUNT | Lake and queue account name |
| BRONZE_CONTAINER, SILVER_CONTAINER, GOLD_CONTAINER, QUARANTINE_CONTAINER, CONTROL_CONTAINER | Storage containers |
| PROCESSING_QUEUE | Queue name, append -poison for the dead-letter queue |
| SYNAPSE_SQL_ENDPOINT, SYNAPSE_DATABASE | Serverless SQL hostname and database |

Keep credentials outside Git. Use ignored local.settings.json for local
Function host settings and deployment settings in Azure.
