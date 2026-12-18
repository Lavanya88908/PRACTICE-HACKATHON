# Silver integration

From the repository root, import the package with the project root on the
Python path. Include silver/ in the Function deployment.

```python
from silver import AzureStorage, LocalStorage, process_silver

# Offline, with Bronze under data/lake/bronze/
result = process_silver("bronze/batch_001/run_001/manifest.json", LocalStorage("data/lake"))

# In the Function, pass the validated manifest dictionary
result = process_silver(manifest, AzureStorage(blob_service_client))
```

These are separate examples. AzureStorage() also supports DefaultAzureCredential
and AZURE_STORAGE_ACCOUNT. Logical paths always use bronze, silver, quarantine
and control. The adapter translates them via the contract's *_CONTAINER settings.
Grant read on Bronze, read/list/write on control and quarantine, and
read/list/write/delete on Silver for partitions that become empty.

Use a single writer across Silver and Gold. Keep batch contents immutable and
use a fresh run_id for explicit replays. On failure, retry the same run before
accepting a later batch. Let file or storage errors propagate to queue retries.
Silver saves the pre-write result under control/silver_runs/<batch>/<run>/pending.json.
A completed Silver invocation returns its original result on same-run retry
so Gold can resume. The caller owns end-to-end completion and audit logging.

The result follows docs/contracts.md. Log by_entity and duration_seconds.
rows_quarantined counts rejected input occurrences, including on replay.
Only the first quarantine file per entity and logical batch is retained.
Pass affected_order_ids and affected_partitions to Gold. Each pair is numeric.
silver_paths lists all current data files. Index fields are order_id,
customer_id and order_purchase_timestamp.

Silver reads existing state into memory for this dataset and replaces only
changed partitions. Last valid input row wins for a natural key. Replaying
older conflicting versions out of sequence is unsupported. Source timestamps
use YYYY-MM-DD HH:MM:SS. Blank optional timestamps become null. Amounts use
decimal(18,2). Unmatched records use year=0000/month=00 and migrate when
the order arrives. Items and payments carry order_purchase_timestamp.
Customers use their earliest associated purchase for partitioning.

Run offline tests with `python -m pytest tests/test_silver.py -q`.
