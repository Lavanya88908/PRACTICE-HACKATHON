# PRACTICE-HACKATHON

ChronosLedger is an Azure pipeline for reconciling Olist orders with delayed
payments and reporting delivery performance. This repository contains the
project scaffold and [shared contracts](docs/contracts.md). The pipeline,
infrastructure and tests are pending implementation.

## Windows and VS Code

Open the repository root in VS Code with the Python extension installed.
Use Python 3.12 and run these commands once in the PowerShell terminal.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
New-Item -ItemType Directory -Force -Path data\raw | Out-Null
```

Select `.venv\Scripts\python.exe` using **Python: Select Interpreter**.
Directly invoking that interpreter works without changing PowerShell script
execution policies. If `py -0p` lists no interpreters, use the full path
to Python 3.12 or run `python -m venv .venv` if `python --version` shows 3.12. You can also use **Python: Create Environment** in VS Code and select Python 3.12.

Extract the four [required CSVs](docs/contracts.md#inputs) into `data/raw/`.
Keep all generated data inside `data/`. Fill in local settings in `.env`.
Use Azure CLI sign-in locally and managed identity in Azure. Never commit
credentials or paste them into the example file.

## Team folders

| Folder | Planned work |
| --- | --- |
| ingestion/ | Batch simulation, manifest and upload |
| silver/ | Validation, quarantine and deduplication |
| gold/ | Reconciliation and monthly KPIs |
| sql/ | Synapse views and demo queries |
| infra/ | Bicep resources and access roles |
| function_app/ | Queue trigger and orchestration |
| tests/ | Contract, replay and integration checks |
| data/ | Local inputs and generated outputs, ignored by Git |
| docs/ | Shared contracts and design decisions |
