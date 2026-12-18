<#
.SYNOPSIS
    Checks Azure CLI login, RBAC permissions, resource providers, Flex Consumption region support, and subscription quotas.
#>
[CmdletBinding()]
param(
    [string]$SubscriptionId = $env:AZURE_SUBSCRIPTION_ID,
    [string]$Location = $(if ($env:AZURE_LOCATION) { $env:AZURE_LOCATION } else { "eastus2" }),
    [string]$ResourceGroup = $env:AZURE_RESOURCE_GROUP
)

$ErrorActionPreference = "Stop"

Write-Host "=== 1. Checking Azure CLI & Bicep ===" -ForegroundColor Cyan
az version --output table | Out-Null
az bicep version

if ($SubscriptionId) {
    az account set --subscription $SubscriptionId
}

$account = az account show --output json | ConvertFrom-Json
$SubscriptionId = $account.id
$userObjectId = az ad signed-in-user show --query id -o tsv
Write-Host "Subscription : $($account.name) ($SubscriptionId)"
Write-Host "Signed-in ID : $userObjectId"
Write-Host "Target Region: $Location"

Write-Host "`n=== 2. Checking RBAC Permissions (Role Assignment Capability) ===" -ForegroundColor Cyan
$scope = if ($ResourceGroup) {
    $rgExists = az group exists --name $ResourceGroup
    if ($rgExists -eq "true") { "/subscriptions/$SubscriptionId/resourceGroups/$ResourceGroup" } else { "/subscriptions/$SubscriptionId" }
} else {
    "/subscriptions/$SubscriptionId"
}

$roles = az role assignment list --assignee $userObjectId --scope $scope --include-inherited --query "[].roleDefinitionName" -o json | ConvertFrom-Json
Write-Host "Effective roles on ${scope}: $($roles -join ', ')"
$canAssignRbac = ($roles -contains "Owner") -or ($roles -contains "User Access Administrator") -or ($roles -contains "Role Based Access Control Administrator")
if (-not $canAssignRbac) {
    Write-Warning "You need Owner, User Access Administrator, or Role Based Access Control Administrator at subscription/RG scope for Bicep RBAC role assignments."
}

Write-Host "`n=== 3. Checking Required Resource Providers ===" -ForegroundColor Cyan
$providers = @(
    "Microsoft.Storage",
    "Microsoft.EventGrid",
    "Microsoft.ServiceBus",
    "Microsoft.Web",
    "Microsoft.Synapse",
    "Microsoft.OperationalInsights",
    "Microsoft.Insights"
)

foreach ($ns in $providers) {
    $state = az provider show --namespace $ns --query "registrationState" -o tsv 2>$null
    Write-Host ("  {0,-32} : {1}" -f $ns, $state)
    if ($state -ne "Registered") {
        Write-Host "    -> Register with: az provider register --namespace $ns --wait" -ForegroundColor Yellow
    }
}

Write-Host "`n=== 4. Checking Flex Consumption (FC1) Availability in $Location ===" -ForegroundColor Cyan
$flexRegions = az functionapp list-flexconsumption-locations --query "[].name" -o json | ConvertFrom-Json
if ($flexRegions -contains $Location) {
    Write-Host "Flex Consumption (FC1) is available in $Location." -ForegroundColor Green
} else {
    Write-Warning "Flex Consumption (FC1) was not listed for '$Location'. Available regions include: $($flexRegions -join ', ')"
}

Write-Host "`n=== 5. Checking Storage & Compute Quotas in $Location ===" -ForegroundColor Cyan
az storage account show-usage --location $Location --output table
az vm list-usage --location $Location --query "[?contains(name.value, 'cores') || contains(name.value, 'TotalRegional')].{Name:name.localizedValue, Current:currentValue, Limit:limit}" --output table
