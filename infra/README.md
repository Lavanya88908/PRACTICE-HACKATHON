# ChronosLedger Azure Infrastructure & Deployment Guide

This folder contains the Azure Bicep Infrastructure as Code templates, parameter example, prerequisite checks, deployment/verification scripts, and cleanup instructions for **ChronosLedger**.

## Architecture Summary

| Requirement | Azure Resource | SKU / Configuration | Cost Notes |
| --- | --- | --- | --- |
| Resource Group | `rg-chronosledger` | Regional container for all resources | Free |
| Lakehouse Storage | ADLS Gen2 (`StorageV2`, `isHnsEnabled: true`) | `Standard_LRS`, Hot tier, `allowSharedKeyAccess: false`, containers: `bronze`, `silver`, `gold`, `quarantine`, `control`, `eventgrid-dlq`, `synapse` | ~$0.02/GB/month + transactions |
| Bronze Lifecycle | Storage Management Policy (`default`) | Moves `bronze/` block blobs to `Cold` tier after **30 days** and deletes after **90 days** | Reduces cold storage cost automatically |
| Event Routing | Event Grid System Topic + Subscription | `Microsoft.Storage.BlobCreated` filtered to `/blobServices/default/containers/bronze/blobs/` + suffix `/manifest.json` + `data.api` in `[PutBlob, PutBlockList, FlushWithClose]`; Event Grid DLQ to `eventgrid-dlq` | 100k free operations/month |
| Queue & DLQ | Azure Service Bus Namespace + Queue | `Basic` tier, `disableLocalAuth: true`, `maxDeliveryCount: 5`, `lockDuration: PT5M`, built-in `$DeadLetterQueue` | Zero monthly base fee (~$0.05/M ops) |
| Serverless Compute | Azure Functions **Flex Consumption** (`FC1`) | Linux, Python 3.12, `2048 MB` instance memory, identity-based `AzureWebJobsStorage` on a dedicated non-HNS GPv2 storage account | Scale-to-zero; free grant covers hackathon runs |
| SQL Serving | Azure Synapse Workspace (Serverless SQL `Built-in`) | Entra-only auth (`azureADOnlyAuthentication: true`), no dedicated SQL/Spark pools | Zero idle cost; ~$5/TB scanned (10 MB min/query) |
| Observability | Log Analytics + Application Insights + Blob Read Diagnostics | `PerGB2018` (30-day retention), `StorageRead` logs enabled for partition-pruning byte audit | 5 GB/month free ingestion allowance |

> **Why two storage accounts?** Per Microsoft Azure documentation, `AzureWebJobsStorage` (internal Azure Functions host locks, triggers, and deployment packages) does not support Hierarchical Namespace (`isHnsEnabled: true`). Separating the Function host storage account (`*func*`, HNS disabled) from the ADLS Gen2 lakehouse account (`*lake*`, HNS enabled) keeps internal runtime artifacts isolated from data lake containers and allows strict least-privilege RBAC.

> **Why does Event Grid filter on `/manifest.json` + `data.api`?** The ingestion uploader writes CSV files first and uploads `manifest.json` last. Filtering on `subjectEndsWith: '/manifest.json'` and `data.api` in `['PutBlob', 'PutBlockList', 'FlushWithClose']` ensures incomplete batches (partial CSV uploads or uncommitted staged blocks) never trigger downstream processing.

---

## Least-Privilege RBAC & Zero Secrets

No passwords, keys, SAS tokens, or connection strings are stored in code or Bicep:
- **Storage accounts**: `allowSharedKeyAccess: false` (Microsoft Entra ID / Managed Identity only).
- **Service Bus namespace**: `disableLocalAuth: true` (Microsoft Entra RBAC only).
- **Synapse workspace**: `azureADOnlyAuthentication: true` (SQL password auth disabled; deployment uses an ephemeral in-memory random string only to satisfy the ARM schema).
- **Function App Managed Identity**:
  - `bronze` container: `Storage Blob Data Reader`
  - `silver`, `gold`, `quarantine`, `control` containers: `Storage Blob Data Contributor`
  - `chronos-processing` Service Bus queue: `Azure Service Bus Data Receiver`
  - Function host storage account: `Storage Blob Data Owner`, `Storage Queue Data Contributor`, `Storage Table Data Contributor`
- **Event Grid System Topic Managed Identity**:
  - `chronos-processing` Service Bus queue: `Azure Service Bus Data Sender`
  - `eventgrid-dlq` container: `Storage Blob Data Contributor`
- **Synapse Workspace Managed Identity**:
  - `silver`, `gold` containers: `Storage Blob Data Reader`
  - `synapse` container: `Storage Blob Data Contributor`

---

## 1. Prerequisites, Permissions & Quota Checks

Required tools locally:
- Azure CLI (`az`) with Bicep (`az bicep install`)
- Azure Functions Core Tools v4 (`func`)
- Python 3.12

Sign in and verify RBAC permissions, resource providers, Flex Consumption region support, and subscription quotas:

```powershell
az login
.\infra\scripts\check_prereqs.ps1 -Location eastus2
```

Required deployer permissions:
- `Contributor` + `User Access Administrator` (or `Owner`) on the target subscription or resource group so Bicep can create resources and RBAC role assignments.

---

## 2. Resource Group & Bicep Deployment (Exact CLI Commands)

> **Cost Guardrail:** Do not run deployment commands until you are ready to provision chargeable Azure resources. Preview changes first with `-WhatIf` / dry-run mode.

### Option A: Preview and Deploy via Helper Script

```powershell
# 1. Dry-run preview (What-If)
.\infra\scripts\deploy.ps1 -ResourceGroup rg-chronosledger -Location eastus2

# 2. Deploy infrastructure, publish Function App, and initialize Synapse DB (prompts for 'yes')
.\infra\scripts\deploy.ps1 -ResourceGroup rg-chronosledger -Location eastus2 -Apply
```

### Option B: Manual Exact Azure CLI Commands

```powershell
# 1. Create Resource Group
$RG = "rg-chronosledger"
$LOCATION = "eastus2"
az group create --name $RG --location $LOCATION

# 2. Resolve your Entra Object ID and generate an ephemeral ARM-only SQL placeholder password
$ADMIN_OID = az ad signed-in-user show --query id -o tsv
$TEMP_PWD = "Ch!9" + ([Convert]::ToBase64String((1..24 | ForEach-Object { Get-Random -Maximum 256 })) -replace '[+/=]', 'a')

# 3. Preview (what-if) before creating resources
az deployment group what-if `
  --resource-group $RG `
  --template-file infra/main.bicep `
  --parameters infra/main.bicepparam `
  --parameters location=$LOCATION adminPrincipalId=$ADMIN_OID sqlAdministratorLoginPassword=$TEMP_PWD

# 4. Deploy Bicep template
az deployment group create `
  --resource-group $RG `
  --name chronosledger-infra `
  --template-file infra/main.bicep `
  --parameters infra/main.bicepparam `
  --parameters location=$LOCATION adminPrincipalId=$ADMIN_OID sqlAdministratorLoginPassword=$TEMP_PWD

# 5. Inspect outputs and update local .env
az deployment group show --resource-group $RG --name chronosledger-infra --query properties.outputs -o json
```

### Packaging the Function App (Coordinating Teammate Branches)

The Function App imports `silver` and `gold` alongside `function_app`. Before publishing to Azure, ensure `silver/` (from branch `silver`) and `gold/` (from branch `gold`) are merged or staged together with `function_app/`:

```powershell
# Stage function_app/, silver/, and gold/ into a clean bundle directory and publish
.\infra\scripts\deploy.ps1 -ResourceGroup rg-chronosledger -Location eastus2 -Apply
```

Or publish manually from a staged folder containing `host.json`, `requirements.txt`, `function_app.py`, `orchestrator.py`, `silver/`, and `gold/`:

```powershell
$FUNC_APP = az deployment group show -g $RG -n chronosledger-infra --query properties.outputs.functionAppName.value -o tsv
func azure functionapp publish $FUNC_APP --python
```

---

## 3. Synapse Serverless SQL Setup

1. Open **Azure Synapse Studio** (`synapseDevEndpoint` from deployment outputs).
2. In **Develop -> SQL script**, connect to **Built-in** serverless SQL pool.
3. Create the database with UTF-8 collation (for Brazilian city/state names):
   ```sql
   CREATE DATABASE chronosledger COLLATE Latin1_General_100_BIN2_UTF8;
   ```
4. Switch the database dropdown to `chronosledger`, replace `<account>` in `sql/01_views.sql` and `sql/03_pruning.sql` with `lakeStorageAccountName`, and run `sql/01_views.sql`.

---

## 4. Verification & Live Demo Checks

Run the verification script after deployment:

```powershell
.\infra\scripts\verify.ps1 -ResourceGroup rg-chronosledger
```

### Verifying End-to-End Pipeline & DLQ Routing

1. **Upload Batch 1 and Batch 2** (from repository root with `.env` populated):
   ```powershell
   .\.venv\Scripts\python.exe -m ingestion upload batch_001
   .\.venv\Scripts\python.exe -m ingestion upload batch_002
   ```
2. **Check Application Insights Logs** (or `control/batch_audit/<batch_id>/<run_id>.json`):
   ```powershell
   az monitor app-insights query --app <appInsightsName> --resource-group rg-chronosledger --analytics-query "traces | order by timestamp desc | take 20"
   ```
3. **Demonstrate Poison Message -> Service Bus DLQ** (without failing the pipeline):
   - Upload a malformed `manifest.json` (e.g., invalid JSON or wrong `expected_rows`) to `bronze/bad_batch/run_bad/manifest.json`, OR send an invalid JSON message directly to `chronos-processing`.
   - After `maxDeliveryCount` (5) attempts, inspect the Dead Letter Queue count:
     ```powershell
     az servicebus queue show -g rg-chronosledger --namespace-name <serviceBusNamespaceName> --name chronos-processing --query countDetails
     ```
   - `deadLetterMessageCount` increments while valid batches continue processing normally.

---

## 5. Cleanup (Stop All Charges)

Delete the Resource Group when the hackathon/demo is complete:

```powershell
.\infra\scripts\cleanup.ps1 -ResourceGroup rg-chronosledger
```

Or via Azure CLI:

```powershell
az group delete --name rg-chronosledger --yes --no-wait
```
