@description('Azure region for Synapse Workspace.')
param location string

@description('Synapse workspace name (globally unique lowercase alphanumeric or hyphens).')
param synapseWorkspaceName string

@description('ADLS Gen2 storage account name.')
param lakeStorageAccountName string

@description('Container names.')
param bronzeContainerName string = 'bronze'
param silverContainerName string = 'silver'
param goldContainerName string = 'gold'
param quarantineContainerName string = 'quarantine'
param controlContainerName string = 'control'
param synapseContainerName string = 'synapse'

@description('Service Bus namespace and queue names for optional operator verification/demo RBAC.')
param serviceBusNamespaceName string
param processingQueueName string = 'chronos-processing'

@description('SQL administrator login placeholder; disabled immediately by azureADOnlyAuthentication=true.')
param sqlAdministratorLogin string = 'chronos_sqladmin_disabled'

@secure()
@description('Ephemeral high-entropy password required by Synapse ARM schema; never stored in repo or used when Entra-only auth is active.')
param sqlAdministratorLoginPassword string

@description('Microsoft Entra Object ID of the workspace administrator / demo operator (optional, recommended).')
param adminPrincipalId string = ''

@description('Optional client IPv4 address for Synapse firewall rule (leave empty to allow only Azure services or add manually later).')
param clientIpAddress string = ''

// Built-in RBAC role definition IDs
var roleStorageBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var roleStorageBlobDataReader = '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'
var roleServiceBusDataSender = '69a216fc-b8fb-44d8-bc22-1f3c2cd2e339'
var roleServiceBusDataReceiver = '4f6d3b9b-027b-4f4c-9142-0e5a2a2247e0'

resource lakeStorage 'Microsoft.Storage/storageAccounts@2023-05-01' existing = {
  name: lakeStorageAccountName
}

resource lakeBlobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' existing = {
  parent: lakeStorage
  name: 'default'
}

resource bronzeContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: bronzeContainerName
}

resource silverContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: silverContainerName
}

resource goldContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: goldContainerName
}

resource quarantineContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: quarantineContainerName
}

resource controlContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: controlContainerName
}

resource synapseContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: synapseContainerName
}

resource serviceBusNamespace 'Microsoft.ServiceBus/namespaces@2022-10-01-preview' existing = {
  name: serviceBusNamespaceName
}

resource processingQueue 'Microsoft.ServiceBus/namespaces/queues@2022-10-01-preview' existing = {
  parent: serviceBusNamespace
  name: processingQueueName
}

resource synapseWorkspace 'Microsoft.Synapse/workspaces@2021-06-01' = {
  name: synapseWorkspaceName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: union({
    defaultDataLakeStorage: {
      accountUrl: lakeStorage.properties.primaryEndpoints.dfs
      filesystem: synapseContainer.name
    }
    publicNetworkAccess: 'Enabled'
    sqlAdministratorLogin: sqlAdministratorLogin
    sqlAdministratorLoginPassword: sqlAdministratorLoginPassword
  }, empty(adminPrincipalId) ? {} : {
    cspWorkspaceAdminProperties: {
      initialWorkspaceAdminObjectId: adminPrincipalId
    }
  })
}

resource synapseEntraOnly 'Microsoft.Synapse/workspaces/azureADOnlyAuthentications@2021-06-01-preview' = {
  parent: synapseWorkspace
  name: 'default'
  properties: {
    azureADOnlyAuthentication: true
  }
}

resource allowAzureServices 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = {
  parent: synapseWorkspace
  name: 'AllowAllWindowsAzureIps'
  properties: {
    startIpAddress: '0.0.0.0'
    endIpAddress: '0.0.0.0'
  }
}

resource allowClientIp 'Microsoft.Synapse/workspaces/firewallRules@2021-06-01' = if (!empty(clientIpAddress)) {
  parent: synapseWorkspace
  name: 'DeployerClientIp'
  properties: {
    startIpAddress: clientIpAddress
    endIpAddress: clientIpAddress
  }
}

// Synapse Managed Identity least-privilege storage access
resource synapseDefaultFsContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(synapseContainer.id, synapseWorkspace.id, roleStorageBlobDataContributor)
  scope: synapseContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: synapseWorkspace.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource synapseSilverReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(silverContainer.id, synapseWorkspace.id, roleStorageBlobDataReader)
  scope: silverContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: synapseWorkspace.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource synapseGoldReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(goldContainer.id, synapseWorkspace.id, roleStorageBlobDataReader)
  scope: goldContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: synapseWorkspace.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// Optional operator RBAC (Entra pass-through for Synapse Serverless SQL, Bronze uploader, and audit/DLQ inspection)
resource operatorBronzeContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(bronzeContainer.id, adminPrincipalId, roleStorageBlobDataContributor)
  scope: bronzeContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

resource operatorSilverReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(silverContainer.id, adminPrincipalId, roleStorageBlobDataReader)
  scope: silverContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

resource operatorGoldReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(goldContainer.id, adminPrincipalId, roleStorageBlobDataReader)
  scope: goldContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

resource operatorQuarantineReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(quarantineContainer.id, adminPrincipalId, roleStorageBlobDataReader)
  scope: quarantineContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

resource operatorControlReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(controlContainer.id, adminPrincipalId, roleStorageBlobDataReader)
  scope: controlContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

resource operatorQueueSender 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(processingQueue.id, adminPrincipalId, roleServiceBusDataSender)
  scope: processingQueue
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleServiceBusDataSender)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

resource operatorQueueReceiver 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(adminPrincipalId)) {
  name: guid(processingQueue.id, adminPrincipalId, roleServiceBusDataReceiver)
  scope: processingQueue
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleServiceBusDataReceiver)
    principalId: adminPrincipalId
    principalType: 'User'
  }
}

output synapseWorkspaceId string = synapseWorkspace.id
output synapseWorkspaceName string = synapseWorkspace.name
output synapsePrincipalId string = synapseWorkspace.identity.principalId
output synapseSqlEndpoint string = '${synapseWorkspace.name}-ondemand.sql.azuresynapse.net'
output synapseDevEndpoint string = 'https://${synapseWorkspace.name}.dev.azuresynapse.net'
output entraOnlyEnabled bool = synapseEntraOnly.properties.azureADOnlyAuthentication
