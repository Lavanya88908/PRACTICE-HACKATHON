<#
.SYNOPSIS
    Deploys ChronosLedger Azure infrastructure (Bicep) and packages the Python Function App.
    Runs What-If preview by default; pass -Apply to deploy chargeable resources after confirmation.
#>
[CmdletBinding()]
param(
    [string]$ResourceGroup = $(if ($env:AZURE_RESOURCE_GROUP) { $env:AZURE_RESOURCE_GROUP } else { "rg-chronosledger" }),
    [string]$Location = $(if ($env:AZURE_LOCATION) { $env:AZURE_LOCATION } else { "eastus2" }),
    [string]$ParamFile = "infra/main.bicepparam",
    [switch]$Apply,
    [switch]$SkipCodePublish,
    [switch]$SkipSynapseDbInit
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path

function New-EphemeralSqlPassword {
    # Generates a high-entropy 32-char password satisfying ARM Synapse schema; disabled immediately by Entra-only auth.
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $bytes = New-Object byte[] 24
    $rng.GetBytes($bytes)
    $b64 = [Convert]::ToBase64String($bytes) -replace '[+/=]', 'a'
    return "Ch!9$b64"
}

Write-Host "Repository root: $RepoRoot" -ForegroundColor Cyan
Write-Host "Resource Group : $ResourceGroup ($Location)"
Write-Host "Parameter File : $ParamFile"

$adminObjectId = az ad signed-in-user show --query id -o tsv
if (-not $adminObjectId) {
    throw "Unable to resolve signed-in Microsoft Entra object ID. Run 'az login' first."
}

$clientIp = ""
try {
    $clientIp = (Invoke-RestMethod -Uri "https://api.ipify.org" -TimeoutSec 5).Trim()
} catch {
    Write-Warning "Could not auto-detect public IPv4 address for Synapse firewall rule; continuing without clientIpAddress."
}

Write-Host "`n=== Step 1: Validating Bicep Template ===" -ForegroundColor Cyan
az bicep build --file (Join-Path $RepoRoot "infra\main.bicep") --stdout | Out-Null

$tempSqlPassword = New-EphemeralSqlPassword
$rgExists = az group exists --name $ResourceGroup

if (-not $Apply) {
    Write-Host "`n=== Dry-Run Mode (What-If) ===" -ForegroundColor Yellow
    if ($rgExists -ne "true") {
        Write-Host "Resource group '$ResourceGroup' does not exist yet."
        Write-Host "Run with -Apply after reviewing permissions/quotas to create the RG and deploy resources."
        exit 0
    }
    az deployment group what-if `
        --resource-group $ResourceGroup `
        --template-file (Join-Path $RepoRoot "infra\main.bicep") `
        --parameters (Join-Path $RepoRoot $ParamFile) `
        --parameters location=$Location adminPrincipalId=$adminObjectId clientIpAddress=$clientIp sqlAdministratorLoginPassword=$tempSqlPassword
    Write-Host "`nDry-run complete. Re-run with -Apply to provision resources." -ForegroundColor Green
    exit 0
}

Write-Host "`nAbout to create/update chargeable Azure resources in '$ResourceGroup' ($Location)." -ForegroundColor Yellow
$confirm = Read-Host "Type 'yes' to continue"
if ($confirm -ne "yes") {
    Write-Host "Deployment cancelled by user." -ForegroundColor Red
    exit 1
}

Write-Host "`n=== Step 2: Ensuring Resource Group ===" -ForegroundColor Cyan
az group create --name $ResourceGroup --location $Location --output table

Write-Host "`n=== Step 3: Deploying Bicep Infrastructure ===" -ForegroundColor Cyan
$deploymentJson = az deployment group create `
    --resource-group $ResourceGroup `
    --name "chronosledger-infra" `
    --template-file (Join-Path $RepoRoot "infra\main.bicep") `
    --parameters (Join-Path $RepoRoot $ParamFile) `
    --parameters location=$Location adminPrincipalId=$adminObjectId clientIpAddress=$clientIp sqlAdministratorLoginPassword=$tempSqlPassword `
    --output json

$outputs = ($deploymentJson | ConvertFrom-Json).properties.outputs
$funcAppName = $outputs.functionAppName.value
$lakeAccount = $outputs.lakeStorageAccountName.value
$synapseName = $outputs.synapseWorkspaceName.value
$synapseSql = $outputs.synapseSqlEndpoint.value
$sbNamespace = $outputs.serviceBusNamespaceName.value
$queueName = $outputs.processingQueueName.value

Write-Host "`nProvisioned outputs:" -ForegroundColor Green
Write-Host "  AZURE_STORAGE_ACCOUNT = $lakeAccount"
Write-Host "  SERVICE_BUS_NAMESPACE = $sbNamespace"
Write-Host "  PROCESSING_QUEUE      = $queueName"
Write-Host "  FUNCTION_APP          = $funcAppName"
Write-Host "  SYNAPSE_WORKSPACE     = $synapseName"
Write-Host "  SYNAPSE_SQL_ENDPOINT  = $synapseSql"

if (-not $SkipCodePublish) {
    Write-Host "`n=== Step 4: Packaging and Publishing Function App ===" -ForegroundColor Cyan
    $requiredDirs = @("function_app", "silver", "gold")
    foreach ($dir in $requiredDirs) {
        if (-not (Test-Path (Join-Path $RepoRoot "$dir\__init__.py"))) {
            throw "Missing '$dir\__init__.py'. Merge teammate branches (silver, gold, ingestion) before publishing the Function App."
        }
    }

    $stageDir = Join-Path $RepoRoot ".azure\func_stage"
    if (Test-Path $stageDir) { Remove-Item $stageDir -Recurse -Force }
    New-Item -ItemType Directory -Path $stageDir -Force | Out-Null

    Copy-Item (Join-Path $RepoRoot "function_app\host.json") $stageDir
    Copy-Item (Join-Path $RepoRoot "function_app\requirements.txt") $stageDir
    Copy-Item (Join-Path $RepoRoot "function_app\function_app.py") $stageDir
    Copy-Item (Join-Path $RepoRoot "function_app\orchestrator.py") $stageDir
    Copy-Item (Join-Path $RepoRoot "silver") (Join-Path $stageDir "silver") -Recurse
    Copy-Item (Join-Path $RepoRoot "gold") (Join-Path $stageDir "gold") -Recurse

    Push-Location $stageDir
    try {
        func azure functionapp publish $funcAppName --python
    } finally {
        Pop-Location
    }
}

if (-not $SkipSynapseDbInit) {
    Write-Host "`n=== Step 5: Initializing Synapse Serverless SQL Database ===" -ForegroundColor Cyan
    $dbName = $(if ($env:SYNAPSE_DATABASE) { $env:SYNAPSE_DATABASE } else { "chronosledger" })
    if (Get-Command sqlcmd -ErrorAction SilentlyContinue) {
        $token = az account get-access-token --resource https://database.windows.net/ --query accessToken -o tsv
        $sql = "IF DB_ID(N'$dbName') IS NULL CREATE DATABASE [$dbName] COLLATE Latin1_General_100_BIN2_UTF8;"
        sqlcmd -S $synapseSql -d master -G -P $token -Q $sql
    } else {
        Write-Host "sqlcmd not found locally. Create the database in Synapse Studio (Built-in pool):" -ForegroundColor Yellow
        Write-Host "  CREATE DATABASE [$dbName] COLLATE Latin1_General_100_BIN2_UTF8;"
    }
}

Write-Host "`nDeployment complete. Run .\infra\scripts\verify.ps1 -ResourceGroup $ResourceGroup to verify." -ForegroundColor Green
