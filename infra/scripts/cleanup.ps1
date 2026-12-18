<#
.SYNOPSIS
    Deletes the ChronosLedger Azure Resource Group to eliminate all ongoing storage and telemetry costs.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroup,
    [switch]$NoWait
)

$ErrorActionPreference = "Stop"

$exists = az group exists --name $ResourceGroup
if ($exists -ne "true") {
    Write-Host "Resource group '$ResourceGroup' does not exist. Nothing to clean up."
    exit 0
}

Write-Warning "This will permanently delete Resource Group '$ResourceGroup' and ALL data/resources inside it."
$confirm = Read-Host "Type the exact resource group name '$ResourceGroup' to confirm deletion"
if ($confirm -ne $ResourceGroup) {
    Write-Host "Cleanup cancelled." -ForegroundColor Red
    exit 1
}

if ($NoWait) {
    az group delete --name $ResourceGroup --yes --no-wait
    Write-Host "Deletion started asynchronously for '$ResourceGroup'." -ForegroundColor Yellow
} else {
    az group delete --name $ResourceGroup --yes
    Write-Host "Resource group '$ResourceGroup' deleted." -ForegroundColor Green
}
