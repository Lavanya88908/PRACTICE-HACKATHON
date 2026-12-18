# ChronosLedger Gold

## Run locally

From the repository root in PowerShell, use the project environment. If needed,
create it first with `py -3.12 -m venv .venv` and install dependencies with
`.\.venv\Scripts\python.exe -m pip install -r requirements.txt`.

```powershell
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe -m pytest -v tests/test_gold.py -k delay_retry_and_replay
```

The tests build typed Silver fixtures in memory and in pytest temporary
directories. They need no account, network, source CSVs or Silver code.
The replay test starts with a partially paid order, an unpaid order and a
mismatch. It adds delayed payments, a duplicate and an orphan, interrupts
the KPI write, retries, then replays under a fresh run ID. Expect four facts,
GMV 22.00, receipts 31.01 including the orphan, and order payments 22.01.

With real local Silver snapshots in data/silver, call from the repository root
using the actual Silver result for each batch. This writes to data/gold.

```python
from gold import LocalLake, process_gold

result = process_gold(silver_result, LocalLake("data"))
print(result)
```

For individual DataFrames use `reconcile(orders, order_items, order_payments,
customers, batch_id)` and `monthly_kpis(facts)` from gold. Supply complete
typed, validated Silver history for the orders in scope.

## Azure Functions handoff

Package the gold directory alongside the function app so it is importable.
Pass the existing BlobServiceClient or construct one using managed identity.

```python
import os
from dataclasses import asdict
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient
from gold import process_gold

account = os.environ["AZURE_STORAGE_ACCOUNT"]
client = BlobServiceClient(f"https://{account}.blob.core.windows.net",
                           credential=DefaultAzureCredential())
metrics = asdict(process_gold(silver_result, client))
for key in ("expected_total", "paid_total"):
    metrics[key] = str(metrics[key])  # exact JSON amounts
```

1. Give the Function identity read access to Silver and read/write access to
   Gold. Use existing containers SILVER_CONTAINER and GOLD_CONTAINER
   (defaults silver and gold).
2. Serialize writers across instances. The orchestrator must save the original
   affected IDs and partitions **before Silver replacement** and reuse them on
   failure. Include affected orders for customer changes and both old and new
   partitions on moves. Bootstrap an empty Gold lake with all IDs and partitions.
3. Finish Silver writes, then pass a mapping or object with batch_id, run_id,
   affected_order_ids and affected_partitions (integer year/month pairs).
   Gold reads canonical silver/{entity}/year=YYYY/month=MM/data.parquet
   snapshots for all four entities in those partitions. A missing file means
   that entity is empty there. Do not pass delta-only files. silver_paths may
   list only the changed files, so Gold derives complete snapshot paths.
4. Mark the run complete only after process_gold returns. Propagate errors
   for retry. Never replace the saved work list with an empty dedup result.
   A fresh run with no affected IDs does no work and returns zero metrics.

Each month preserves unrelated facts, replaces affected IDs and recomputes
KPIs from the resulting month. A single local rename or blob overwrite
publishes each file. Empty replacements remove stale rows after moves.
There is no transaction across files. Readers may see mixed versions during
publication or after a failure. Read after successful completion for the demo.
Replays can refresh updated_at. GoldResult counts, amounts and row counts
cover entire rewritten partitions, including orphan receipts. Do not sum
these snapshots across runs. Compare whole-lake totals using SQL.

## Measures and storage

Gold uses Snappy Parquet at
`gold/{table}/purchase_year=YYYY/purchase_month=MM/data.parquet`.
Integer partition fields are also in each file. For a single local file
use `pyarrow.parquet.ParquetFile(path).read()` to avoid automatic Hive
partition type inference. Unknown purchases use 0000/00 (integer 0, 0)
in facts only. Orphans have null purchase and customer fields.

- Aggregate price plus freight and payments separately per order using Decimal.
  Missing sums are zero. Difference is expected minus paid. An absent order
  with a valid payment is ORPHAN_PAYMENT. Otherwise zero paid wins even at
  zero expected (UNPAID_PENDING). A positive payment within 0.01 inclusive
  is MATCHED, including 0.01 against zero. Other payments are AMOUNT_MISMATCH.
- Group all existing orders by purchase year, month and state. Keep unknown
  states in a null group. GMV sums expected amounts and paid sums receipts
  for these orders. Count distinct non-null customer_unique_id per group.
  Mismatch percentage is 100 times AMOUNT_MISMATCH count divided by all
  orders, including pending. Orphans contribute to none of these KPIs.
- Compare source-local timestamps strictly. Calendar days late are floored
  at zero, so a later time on the same day is late by zero days. Either date
  missing makes both fields null. Late percentage divides late deliveries by
  deliveries with both dates, times 100. Zero denominator yields null.
  Percentages round half up to four places.
- Payment methods count all valid deduplicated Silver transactions, including
  orphan receipts and multiple payment methods on one order.

## Synapse demo

1. With your Azure owner, confirm the account, containers, database, and
   Microsoft Entra access to read the files and create views. Use a UTF-8
   database collation for Brazilian text. Wait for both layers to contain files.
2. In Synapse Studio select Built-in serverless SQL and the chronosledger
   user database. Replace `<account>` in sql/01_views.sql and sql/03_pruning.sql
   and adjust container names if needed. Run 01_views.sql in GO batches.
3. Run sql/02_analytics.sql after Batch 1, Batch 2 and replay. Save status
   counts and sums. Check pending orders fall and replay leaves sums unchanged.
4. Run the two statements in sql/03_pruning.sql **separately**. The first
   groups every month. The second filters the two wildcard path components
   as strings before reading files. Match its values to the January 2018 row.
5. Capture each request ID and the reported data processed from the query
   messages or Monitor > SQL requests for Built-in. Record units and compare
   100 × (1 − month / full). Use the same files and projections. Repeat after
   initial statistics creation. For storage bytes specifically, enable Blob
   read diagnostics in advance with the Azure owner, isolate each run, and
   sum StorageBlobLogs.ResponseBodySize for successful reads of the fact
   prefix in each run window. Exclude unrelated traffic. Storage transfer and
   SQL processed data differ. SQL includes metadata and intermediate data,
   with MB rounding and a 10 MB minimum per query for billing. Small datasets
   may show identical billed amounts. Never claim savings from elapsed time.

See Microsoft's [serverless views](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/create-use-views)
and [data processed](https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/data-processed).
