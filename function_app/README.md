# ChronosLedger Function App Orchestration

This directory contains the Python 3.12 Azure Functions v2 Service Bus queue trigger (`function_app.py`), orchestration/locking logic (`orchestrator.py`), host runtime configuration (`host.json`), and Function dependency list (`requirements.txt`).

## Execution Flow

1. **Event Grid -> Service Bus**: Only completed Bronze `manifest.json` uploads (`PutBlob`, `PutBlockList`, `FlushWithClose`) reach the `chronos-processing` Service Bus queue.
2. **Event & Manifest Validation**: `orchestrator.py` verifies the Event Grid `BlobCreated` schema, confirms `data.url` points to the configured storage account and `bronze` container, downloads `manifest.json`, validates `schema_version`, safe relative paths, SHA-256 checksums, and CSV row counts.
3. **Cloud-Backed Serialization**: Acquires an Azure Blob Lease (`control/locks/pipeline.lock`) with automatic background renewal so concurrent instances never corrupt Silver, Gold, or control state.
4. **Idempotency & Resume**:
   - Completed `(batch_id, run_id)` runs recorded as `SUCCEEDED` in `control/batch_audit/<batch_id>/<run_id>.json` are skipped safely.
   - Invokes `silver.process_silver(manifest, silver.AzureStorage(client))` and checkpoints `SILVER_COMPLETED`.
   - Invokes `gold.process_gold(silver_result, client)` and marks `SUCCEEDED` only after Gold finishes.
5. **Quarantine vs. DLQ**:
   - Row-level data errors are quarantined by `silver.process_silver` under `quarantine/`.
   - Malformed Service Bus messages, invalid manifests, missing/corrupt CSVs, or row-count mismatches raise errors, triggering Service Bus retries (`maxDeliveryCount: 5`) and automatic routing to `$DeadLetterQueue`.

## Local Function Host Setup

Copy the example settings file to an ignored `local.settings.json`, fill in your deployed namespace/storage account names, and run with `az login` active:

```powershell
Copy-Item function_app\local.settings.json.example function_app\local.settings.json
```
