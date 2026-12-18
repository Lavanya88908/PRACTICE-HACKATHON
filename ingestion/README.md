# Bronze ingestion

From the repository root, use the Python 3.12 environment and requirements
in the project README. The generator reads the ZIP directly or takes a
directory containing the four source CSVs. Omit --raw to use RAW_DATA_DIR.

```powershell
$python = ".\.venv\Scripts\python.exe"
& $python -m unittest ingestion.test_ingestion
& $python -m ingestion generate --raw "$HOME\Downloads\archive.zip" --seed 42
& $python -m ingestion upload batch_001
& $python -m ingestion upload batch_002
& $python -m ingestion replay
```

Run one step at a time. Before uploading, set AZURE_STORAGE_ACCOUNT and
BRONZE_CONTAINER (default bronze) in the environment or root .env. Use
az login locally or managed identity in Azure. DefaultAzureCredential
accesses ADLS Gen2 through its Blob endpoint. The container must exist.
Wait for downstream audit success after each upload before continuing.
Record pending counts after Batch 1 and compare Gold counts and totals
before and after replay.

Generation replaces local batches under BATCH_DIR (default data/batches).
Keep the same input order, Python and pandas versions and BATCH_SEED
(default 42) for repeatable CSVs. Preserve the generated folder through
replay. Each upload verifies SHA-256 and counts, then publishes identical
CSV bytes under a fresh run ID. Local manifests use run_id local. The
uploaded manifest includes the actual run ID and UTC creation time.
Retry failed uploads with a fresh run. Ignore incomplete prefixes.

Percentages use the rounded delayed row count as denominator. The first
delayed rows include a whole payable order. The remaining payment rows
in Batch 2 are Batch 1 replays, synthetic orphans and invalid copies.
Invalid orders and items are separate CSVs. Validate before deduplicating
since invalid copies can share keys with valid rows. Original zero-value
payments also require quarantine.

## Infrastructure handoff

Confirm with infrastructure and Function owners before the first upload.

- Provision hierarchical namespace storage and scope the uploader's blob
  write permissions to Bronze. Configure retention for incomplete runs.
- Subscribe Event Grid to Microsoft.Storage.BlobCreated with subject
  prefix /blobServices/default/containers/bronze/blobs/ and suffix
  /manifest.json (adjust for BRONZE_CONTAINER). Forward the Event Grid
  envelope including data.url to the Service Bus processing queue.
- Confirm the queue mechanism. The shared contract names a -poison queue.
  For Service Bus, agree on its built-in DLQ and corresponding trigger
  with the Function owner. Set a finite maximum delivery count, grant
  sender and receiver access separately, and configure Event Grid delivery
  failure storage separately from the consumer DLQ.
- Verify one manifest triggers processing per run with idempotent handling
  of repeated events. Test poison-message routing in a test environment.
