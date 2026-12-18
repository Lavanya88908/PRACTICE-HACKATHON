@description('Azure region for messaging resources.')
param location string

@description('Service Bus namespace name.')
param serviceBusNamespaceName string

@description('Service Bus SKU. Basic supports queues, DLQ, and Microsoft Entra RBAC without a monthly base fee.')
@allowed([
  'Basic'
  'Standard'
])
param serviceBusSku string = 'Basic'

@description('Service Bus queue name for completed manifest events.')
param processingQueueName string = 'chronos-processing'

@description('Maximum delivery attempts before Service Bus moves a poison message to the Dead Letter Queue.')
@minValue(1)
@maxValue(100)
param maxDeliveryCount int = 5

@description('Existing ADLS Gen2 storage account name.')
param lakeStorageAccountName string

@description('Bronze container name to watch for manifest.json uploads.')
param bronzeContainerName string = 'bronze'

@description('Dedicated container name for Event Grid delivery dead-letter blobs.')
param eventGridDlqContainerName string = 'eventgrid-dlq'

// Built-in RBAC role definition IDs
var roleServiceBusDataSender = '69a216fc-b8fb-44d8-bc22-1f3c2cd2e339'
var roleStorageBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'

resource lakeStorage 'Microsoft.Storage/storageAccounts@2023-05-01' existing = {
  name: lakeStorageAccountName
}

resource lakeBlobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' existing = {
  parent: lakeStorage
  name: 'default'
}

resource eventGridDlqContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' existing = {
  parent: lakeBlobService
  name: eventGridDlqContainerName
}

resource serviceBusNamespace 'Microsoft.ServiceBus/namespaces@2022-10-01-preview' = {
  name: serviceBusNamespaceName
  location: location
  sku: {
    name: serviceBusSku
    tier: serviceBusSku
  }
  properties: {
    disableLocalAuth: true
    minimumTlsVersion: '1.2'
  }
}

resource processingQueue 'Microsoft.ServiceBus/namespaces/queues@2022-10-01-preview' = {
  parent: serviceBusNamespace
  name: processingQueueName
  properties: {
    lockDuration: 'PT5M'
    maxSizeInMegabytes: 1024
    maxDeliveryCount: maxDeliveryCount
    deadLetteringOnMessageExpiration: true
    defaultMessageTimeToLive: 'P7D'
    requiresDuplicateDetection: false
    requiresSession: false
  }
}

resource storageSystemTopic 'Microsoft.EventGrid/systemTopics@2023-12-15-preview' = {
  name: 'st-${lakeStorageAccountName}'
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    source: lakeStorage.id
    topicType: 'Microsoft.Storage.StorageAccounts'
  }
}

resource eventGridServiceBusSender 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(processingQueue.id, storageSystemTopic.id, roleServiceBusDataSender)
  scope: processingQueue
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleServiceBusDataSender)
    principalId: storageSystemTopic.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource eventGridDlqBlobContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(eventGridDlqContainer.id, storageSystemTopic.id, roleStorageBlobDataContributor)
  scope: eventGridDlqContainer
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleStorageBlobDataContributor)
    principalId: storageSystemTopic.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource bronzeManifestSubscription 'Microsoft.EventGrid/systemTopics/eventSubscriptions@2023-12-15-preview' = {
  parent: storageSystemTopic
  name: 'bronze-manifest-created'
  dependsOn: [
    eventGridServiceBusSender
    eventGridDlqBlobContributor
  ]
  properties: {
    eventDeliverySchema: 'EventGridSchema'
    filter: {
      includedEventTypes: [
        'Microsoft.Storage.BlobCreated'
      ]
      subjectBeginsWith: '/blobServices/default/containers/${bronzeContainerName}/blobs/'
      subjectEndsWith: '/manifest.json'
      advancedFilters: [
        {
          operatorType: 'StringIn'
          key: 'data.api'
          values: [
            'PutBlob'
            'PutBlockList'
            'FlushWithClose'
          ]
        }
      ]
    }
    deliveryWithResourceIdentity: {
      identity: {
        type: 'SystemAssigned'
      }
      destination: {
        endpointType: 'ServiceBusQueue'
        properties: {
          resourceId: processingQueue.id
        }
      }
    }
    deadLetterWithResourceIdentity: {
      identity: {
        type: 'SystemAssigned'
      }
      deadLetterDestination: {
        endpointType: 'StorageBlob'
        properties: {
          resourceId: lakeStorage.id
          blobContainerName: eventGridDlqContainerName
        }
      }
    }
    retryPolicy: {
      maxDeliveryAttempts: 10
      eventTimeToLiveInMinutes: 1440
    }
  }
}

output serviceBusNamespaceId string = serviceBusNamespace.id
output serviceBusNamespaceName string = serviceBusNamespace.name
output serviceBusFqdn string = '${serviceBusNamespace.name}.servicebus.windows.net'
output processingQueueId string = processingQueue.id
output processingQueueName string = processingQueue.name
output systemTopicName string = storageSystemTopic.name
output eventSubscriptionName string = bronzeManifestSubscription.name
