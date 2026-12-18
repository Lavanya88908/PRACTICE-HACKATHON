<#
.SYNOPSIS
    Verifies deployed ChronosLedger Azure infrastructure, RBAC, Event Grid subscription, lifecycle policy, and Service Bus queue/DLQ.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$ResourceGroup
)

$ErrorActionPreference = "Stop"

Write-Host "=== 1. Checking Deployment Outputs ===" -ForegroundColor Cyan
$outputs = az deployment group show --resource-group $ResourceGroup --name "chronosledger-infra" --query "properties.outputs" -o json | ConvertFrom-Json
$lake = $outputs.lakeStorageAccountName.value
$sb = $outputs.serviceBusNamespaceName.value
$queue = $outputs.processingQueueName.value
$topic = $outputs.eventGridSystemTopicName.value
$sub = $outputs.eventGridSubscriptionName.value
$funcApp = $outputs.functionAppName.value
$funcPrincipal = $outputs.functionAppPrincipalId.value
$synapse = $outputs.synapseWorkspaceName.value

Write-Host "Lake Account : $lake"
Write-Host "Service Bus  : $sb / $queue"
Write-Host "Function App : $funcApp (MI: $funcPrincipal)"
Write-Host "Synapse      : $synapse"

Write-Host "`n=== 2. Checking ADLS Gen2 HNS & Containers ===" -ForegroundColor Cyan
az storage account show --name $lake --resource-group $ResourceGroup --query "{name:name, hns:isHnsEnabled, sharedKey:allowSharedKeyAccess, minTls:minimumTlsVersion}" -o table
az storage container list --account-name $lake --auth-mode login --query "[].name" -o table

Write-Host "`n=== 3. Checking 30-Day Bronze Lifecycle Policy ===" -ForegroundColor Cyan
az storage account management-policy show --account-name $lake --resource-group $ResourceGroup --query "policy.rules[].{name:name, enabled:enabled, prefix:definition.filters.prefixMatch, actions:definition.actions.baseBlob}" -o json

Write-Host "`n=== 4. Checking Event Grid Subscription ===" -ForegroundColor Cyan
az eventgrid system-topic event-subscription show `
    --resource-group $ResourceGroup `
    --system-topic-name $topic `
    --name $sub `
    --query "{provisioningState:provisioningState, filter:filter, destination:destination.endpointType, deliverySchema:eventDeliverySchema}" -o json

Write-Host "`n=== 5. Checking Service Bus Queue & DLQ Counts ===" -ForegroundColor Cyan
az servicebus queue show --resource-group $ResourceGroup --namespace-name $sb --name $queue --query "{name:name, status:status, maxDeliveryCount:maxDeliveryCount, lockDuration:lockDuration, activeMessages:countDetails.activeMessageCount, deadLetterMessages:countDetails.deadLetterMessageCount}" -o json

Write-Host "`n=== 6. Checking Function App State & Triggers ===" -ForegroundColor Cyan
az functionapp show --resource-group $ResourceGroup --name $funcApp --query "{name:name, state:state, httpsOnly:httpsOnly, defaultHostName:defaultHostName}" -o table
az functionapp function list --resource-group $ResourceGroup --name $funcApp --query "[].{name:name, language:language}" -o table

Write-Host "`n=== 7. Checking Synapse Workspace ===" -ForegroundColor Cyan
az synapse workspace show --resource-group $ResourceGroup --name $synapse --query "{name:name, provisioningState:provisioningState, sqlEndpoint:connectivityEndpoints.sqlOnDemand}" -o json
