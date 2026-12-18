@description('Azure region for the Function App.')
param location string

@description('Function App name.')
param functionAppName string

@description('Application Insights connection string.')
param appInsightsConnectionString string

@description('ADLS Gen2 storage account name.')
param lakeStorageAccountName string

@description('Function host storage account name (non-HNS GPv2).')
param hostStorageAccountName string

@description('Deployment package container in the host storage account.')
param deploymentContainerName string = 'app-package'

@description('Service Bus namespace name.')
param serviceBusNamespaceName string

@description('Service Bus queue name.')
param processingQueueName string = 'chronos-processing'

@description('Lake container names.')
param bronzeContainerName string = 'bronze'
param silverContainerName string = 'silver'
param goldContainerName string = 'gold'
param quarantineContainerName string = 'quarantine'
param controlContainerName string = 'control'

@description('Instance memory in MB for Flex Consumption (512, 2048, or 4096). 2048 MB handles Olist pandas/pyarrow batches cleanly.')
@allowed([
  512
  2048
  4096
])
param instanceMemoryMB int = 2048

// Built-in RBAC role definition IDs
var roleStorageBlobDataOwner = 'b7e6dc6d-f1e8-4753-8033-0f276bb0955b'
var roleStorageBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var roleStorageBlobDataReader = '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'
var roleStorageQueueDataContributor = '974c5e8b-45b9-4653-ba55-5f855dd0fb88'
var roleStorageTableDataContributor = '0a9a7e1f-b9d0-4cc4-a60d-0319b160aaa3'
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

resource hostStorage 'Microsoft.Storage/storageAccounts@2023-05-01' existing = {
  name: hostStorageAccountName
}

resource serviceBusNamespace 'Microsoft.ServiceBus/namespaces@2022-10-01-preview' existing = {
  name: serviceBusNamespaceName
}

resource processingQueue 'Microsoft.ServiceBus/namespaces/queues@2022-10-01-preview' existing = {
  parent: serviceBusNamespace
  name: processingQueueName
}

resource hostingPlan 'Microsoft.Web/serverfarms@2024-04-01' = {
  name: '${functionAppName}-plan'
  location: location
  sku: {
    name: 'FC1'
    tier: 'FlexConsumption'
  }
  kind: 'functionapp,linux'
  properties: {
    reserved: true
  }
}

resource functionApp 'Microsoft.Web/sites@2024-04-01' = {
  name: functionAppName
  location: location
  kind: 'functionapp,linux'
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    serverFarmId: hostingPlan.id
    httpsOnly: true
    functionAppConfig: {
      deployment: {
        storage: {
          type: 'blobContainer'
          value: '${hostStorage.properties.primaryEndpoints.blob}${deploymentContainerName}'
          authentication: {
            type: 'SystemAssignedIdentity'
          }
        }
      }
      runtime: {
        name: 'python'
        version: '3.12'
      }
      scaleAndConcurrency: {
        maximumInstanceCount: 40
        instanceMemoryMB: instanceMemoryMB
      }
    }
    siteConfig: {
      minTlsVersion: '1.2'
      ftpsState: 'Disabled'
      appSettings: [
        {
          name: 'AzureWebJobsStorage__accountName'
          value: hostStorage.name
        }
        {
          name: 'AzureWebJobsStorage__credential'
          value: 'managedidentity'
        }
        {
          name: 'APPLICATIONINSIGHTS_CONNECTION_STRING'
          value: appInsightsConnectionString
        }
        {
          name: 'SERVICEBUS_CONNECTION__fullyQualifiedNamespace'
          value: '${serviceBusNamespace.name}.servicebus.windows.net'
        }
        {
          name: 'AZURE_STORAGE_ACCOUNT'
          value: lakeStorage.name
        }
        {
          name: 'BRONZE_CONTAINER'
          value: bronzeContainerName
        }
        {
          name: 'SILVER_CONTAINER'
          value: silverContainerName
        }
        {
          name: 'GOLD_CONTAINER'
          value: goldContainerName
        }
        {
          name: 'QUARANTINE_CONTAINER'
          value: quarantineContainerName
        }
        {
          name: 'CONTROL_CONTAINER'
          value: controlContainerName
        }
        {
          name: 'PROCESSING_QUEUE'
          value: processingQueueName
        }
        {
          name: 'PIPELINE_LOCK_WAIT_SECONDS'
          value: '300'
        }
        {
          name: 'PIPELINE_LOCK_LEASE_SECONDS'
          value: '60'
        }
      ]
    }
  }
}

// Function Host Storage RBAC (Blob Owner, Queue Contributor, Table Contributor)
resource hostBlobOwner 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(hostStorage.id, functionApp.id, roleStorageBlobDataOwner)
  scope: hostStorage
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataOwner)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource hostQueueContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(hostStorage.id, functionApp.id, roleStorageQueueDataContributor)
  scope: hostStorage
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageQueueDataContributor)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource hostTableContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(hostStorage.id, functionApp.id, roleStorageTableDataContributor)
  scope: hostStorage
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageTableDataContributor)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// Least-privilege container-scoped Data Lake RBAC
resource bronzeReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(bronzeContainer.id, functionApp.id, roleStorageBlobDataReader)
  scope: bronzeContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataReader)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

var rwLakeContainers = [
  {
    name: 'silver'
    resourceId: silverContainer.id
  }
  {
    name: 'gold'
    resourceId: goldContainer.id
  }
  {
    name: 'quarantine'
    resourceId: quarantineContainer.id
  }
  {
    name: 'control'
    resourceId: controlContainer.id
  }
]

resource silverContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(silverContainer.id, functionApp.id, roleStorageBlobDataContributor)
  scope: silverContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource goldContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(goldContainer.id, functionApp.id, roleStorageBlobDataContributor)
  scope: goldContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource quarantineContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(quarantineContainer.id, functionApp.id, roleStorageBlobDataContributor)
  scope: quarantineContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource controlContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(controlContainer.id, functionApp.id, roleStorageBlobDataContributor)
  scope: controlContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

// Least-privilege Service Bus queue receiver
resource queueReceiver 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(processingQueue.id, functionApp.id, roleServiceBusDataReceiver)
  scope: processingQueue
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleServiceBusDataReceiver)
    principalId: functionApp.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output functionAppId string = functionApp.id
output functionAppName string = functionApp.name
output functionAppPrincipalId string = functionApp.identity.principalId
output functionAppDefaultHostname string = functionApp.properties.defaultHostName
output hostingPlanId string = hostingPlan.id
output rwContainerCount int = length(rwLakeContainers)
