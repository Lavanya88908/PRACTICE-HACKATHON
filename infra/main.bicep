targetScope = 'resourceGroup'

@description('Azure region for all ChronosLedger resources.')
param location string = resourceGroup().location

@description('Short lowercase alphanumeric project prefix (3-10 characters).')
@minLength(3)
@maxLength(10)
param projectPrefix string = 'chronos'

@description('Optional override for the ADLS Gen2 lakehouse storage account name.')
param lakeStorageAccountName string = ''

@description('Optional override for the Function App host storage account name.')
param hostStorageAccountName string = ''

@description('Optional override for the Service Bus namespace name.')
param serviceBusNamespaceName string = ''

@description('Optional override for the Function App name.')
param functionAppName string = ''

@description('Optional override for the Synapse workspace name.')
param synapseWorkspaceName string = ''

@description('Service Bus SKU. Basic is zero-base-cost and supports queues, DLQ, and Microsoft Entra RBAC.')
@allowed([
  'Basic'
  'Standard'
])
param serviceBusSku string = 'Basic'

@description('Service Bus queue name for completed manifest events.')
param processingQueueName string = 'chronos-processing'

@description('Maximum delivery attempts before poison messages move to Service Bus $DeadLetterQueue.')
@minValue(1)
@maxValue(100)
param maxDeliveryCount int = 5

@description('Flex Consumption instance memory in MB (512, 2048, or 4096).')
@allowed([
  512
  2048
  4096
])
param functionInstanceMemoryMB int = 2048

@description('Bronze storage container lifecycle thresholds in days.')
@minValue(1)
param bronzeColdTierDays int = 30
@minValue(2)
param bronzeExpireDays int = 90

@description('Container names matching ChronosLedger shared contracts.')
param bronzeContainerName string = 'bronze'
param silverContainerName string = 'silver'
param goldContainerName string = 'gold'
param quarantineContainerName string = 'quarantine'
param controlContainerName string = 'control'
param eventGridDlqContainerName string = 'eventgrid-dlq'
param synapseContainerName string = 'synapse'
param deploymentContainerName string = 'app-package'

@description('Microsoft Entra Object ID of the deploying operator/admin for Synapse & storage RBAC.')
param adminPrincipalId string = ''

@description('Optional deployer public IPv4 address for Synapse workspace firewall rule.')
param clientIpAddress string = ''

@description('Placeholder SQL admin login disabled immediately via azureADOnlyAuthentication=true.')
param sqlAdministratorLogin string = 'chronos_sqladmin_disabled'

@secure()
@description('Ephemeral high-entropy password supplied at deploy time; SQL auth is disabled by Entra-only mode.')
param sqlAdministratorLoginPassword string

var cleanPrefix = toLower(replace(projectPrefix, '-', ''))
var suffix = uniqueString(resourceGroup().id)

var resolvedLakeStorageName = !empty(lakeStorageAccountName)
  ? lakeStorageAccountName
  : take('${cleanPrefix}lake${suffix}', 24)
var resolvedHostStorageName = !empty(hostStorageAccountName)
  ? hostStorageAccountName
  : take('${cleanPrefix}func${suffix}', 24)
var resolvedServiceBusName = !empty(serviceBusNamespaceName)
  ? serviceBusNamespaceName
  : '${cleanPrefix}-sb-${suffix}'
var resolvedFunctionAppName = !empty(functionAppName)
  ? functionAppName
  : '${cleanPrefix}-func-${suffix}'
var resolvedSynapseName = !empty(synapseWorkspaceName)
  ? synapseWorkspaceName
  : '${cleanPrefix}-syn-${suffix}'

module monitoring 'modules/monitoring.bicep' = {
  name: 'chronos-monitoring'
  params: {
    location: location
    projectPrefix: cleanPrefix
  }
}

module storage 'modules/storage.bicep' = {
  name: 'chronos-storage'
  params: {
    location: location
    lakeStorageAccountName: resolvedLakeStorageName
    hostStorageAccountName: resolvedHostStorageName
    bronzeContainerName: bronzeContainerName
    silverContainerName: silverContainerName
    goldContainerName: goldContainerName
    quarantineContainerName: quarantineContainerName
    controlContainerName: controlContainerName
    eventGridDlqContainerName: eventGridDlqContainerName
    synapseContainerName: synapseContainerName
    deploymentContainerName: deploymentContainerName
    bronzeColdTierDays: bronzeColdTierDays
    bronzeExpireDays: bronzeExpireDays
    logAnalyticsWorkspaceId: monitoring.outputs.logAnalyticsWorkspaceId
  }
}

module messaging 'modules/messaging.bicep' = {
  name: 'chronos-messaging'
  dependsOn: [
    storage
  ]
  params: {
    location: location
    serviceBusNamespaceName: resolvedServiceBusName
    serviceBusSku: serviceBusSku
    processingQueueName: processingQueueName
    maxDeliveryCount: maxDeliveryCount
    lakeStorageAccountName: storage.outputs.lakeStorageName
    bronzeContainerName: bronzeContainerName
    eventGridDlqContainerName: eventGridDlqContainerName
  }
}

module functionApp 'modules/function_app.bicep' = {
  name: 'chronos-function-app'
  dependsOn: [
    storage
    messaging
  ]
  params: {
    location: location
    functionAppName: resolvedFunctionAppName
    appInsightsConnectionString: monitoring.outputs.appInsightsConnectionString
    lakeStorageAccountName: storage.outputs.lakeStorageName
    hostStorageAccountName: storage.outputs.hostStorageName
    deploymentContainerName: deploymentContainerName
    serviceBusNamespaceName: messaging.outputs.serviceBusNamespaceName
    processingQueueName: messaging.outputs.processingQueueName
    bronzeContainerName: bronzeContainerName
    silverContainerName: silverContainerName
    goldContainerName: goldContainerName
    quarantineContainerName: quarantineContainerName
    controlContainerName: controlContainerName
    instanceMemoryMB: functionInstanceMemoryMB
  }
}

module synapse 'modules/synapse.bicep' = {
  name: 'chronos-synapse'
  dependsOn: [
    storage
    messaging
  ]
  params: {
    location: location
    synapseWorkspaceName: resolvedSynapseName
    lakeStorageAccountName: storage.outputs.lakeStorageName
    bronzeContainerName: bronzeContainerName
    silverContainerName: silverContainerName
    goldContainerName: goldContainerName
    quarantineContainerName: quarantineContainerName
    controlContainerName: controlContainerName
    synapseContainerName: synapseContainerName
    serviceBusNamespaceName: messaging.outputs.serviceBusNamespaceName
    processingQueueName: messaging.outputs.processingQueueName
    sqlAdministratorLogin: sqlAdministratorLogin
    sqlAdministratorLoginPassword: sqlAdministratorLoginPassword
    adminPrincipalId: adminPrincipalId
    clientIpAddress: clientIpAddress
  }
}

output resourceGroupName string = resourceGroup().name
output location string = location
output lakeStorageAccountName string = storage.outputs.lakeStorageName
output lakeDfsEndpoint string = storage.outputs.lakeDfsEndpoint
output hostStorageAccountName string = storage.outputs.hostStorageName
output serviceBusNamespaceName string = messaging.outputs.serviceBusNamespaceName
output processingQueueName string = messaging.outputs.processingQueueName
output eventGridSystemTopicName string = messaging.outputs.systemTopicName
output eventGridSubscriptionName string = messaging.outputs.eventSubscriptionName
output functionAppName string = functionApp.outputs.functionAppName
output functionAppPrincipalId string = functionApp.outputs.functionAppPrincipalId
output functionAppHostname string = functionApp.outputs.functionAppDefaultHostname
output synapseWorkspaceName string = synapse.outputs.synapseWorkspaceName
output synapseSqlEndpoint string = synapse.outputs.synapseSqlEndpoint
output synapseDevEndpoint string = synapse.outputs.synapseDevEndpoint
output appInsightsName string = monitoring.outputs.appInsightsName
output logAnalyticsWorkspaceName string = monitoring.outputs.logAnalyticsWorkspaceName
