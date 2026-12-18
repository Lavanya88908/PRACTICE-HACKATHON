@description('Azure region for storage accounts.')
param location string

@description('ADLS Gen2 storage account name (3-24 lowercase alphanumeric).')
@minLength(3)
@maxLength(24)
param lakeStorageAccountName string

@description('Dedicated non-HNS storage account name for Azure Functions host state (AzureWebJobsStorage).')
@minLength(3)
@maxLength(24)
param hostStorageAccountName string

@description('Container names matching ChronosLedger shared contracts.')
param bronzeContainerName string = 'bronze'
param silverContainerName string = 'silver'
param goldContainerName string = 'gold'
param quarantineContainerName string = 'quarantine'
param controlContainerName string = 'control'
param eventGridDlqContainerName string = 'eventgrid-dlq'
param synapseContainerName string = 'synapse'
param deploymentContainerName string = 'app-package'

@description('Number of days after modification before Bronze blobs move to the Cold tier.')
@minValue(1)
param bronzeColdTierDays int = 30

@description('Number of days after modification before Bronze blobs expire and are deleted.')
@minValue(2)
param bronzeExpireDays int = 90

@description('Log Analytics Workspace resource ID for StorageRead diagnostic logs (enables Synapse byte-scan auditing).')
param logAnalyticsWorkspaceId string

resource lakeStorage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: lakeStorageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    accessTier: 'Hot'
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
  }
}

resource lakeBlobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: lakeStorage
  name: 'default'
}

var lakeContainers = [
  bronzeContainerName
  silverContainerName
  goldContainerName
  quarantineContainerName
  controlContainerName
  eventGridDlqContainerName
  synapseContainerName
]

resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [
  for name in lakeContainers: {
    parent: lakeBlobService
    name: name
    properties: {
      publicAccess: 'None'
    }
  }
]

resource bronzeLifecyclePolicy 'Microsoft.Storage/storageAccounts/managementPolicies@2023-05-01' = {
  parent: lakeStorage
  name: 'default'
  dependsOn: containers
  properties: {
    policy: {
      rules: [
        {
          name: 'bronze-cold-and-expire'
          enabled: true
          type: 'Lifecycle'
          definition: {
            filters: {
              blobTypes: [
                'blockBlob'
              ]
              prefixMatch: [
                '${bronzeContainerName}/'
              ]
            }
            actions: {
              baseBlob: {
                tierToCold: {
                  daysAfterModificationGreaterThan: bronzeColdTierDays
                }
                delete: {
                  daysAfterModificationGreaterThan: bronzeExpireDays
                }
              }
            }
          }
        }
      ]
    }
  }
}

resource lakeBlobDiagnostics 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'lake-blob-read-logs'
  scope: lakeBlobService
  properties: {
    workspaceId: logAnalyticsWorkspaceId
    logs: [
      {
        category: 'StorageRead'
        enabled: true
      }
    ]
  }
}

// Azure Functions host storage (AzureWebJobsStorage) requires a standard GPv2 account with HNS disabled.
resource hostStorage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: hostStorageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: false
    accessTier: 'Hot'
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
  }
}

resource hostBlobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: hostStorage
  name: 'default'
}

resource deploymentContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: hostBlobService
  name: deploymentContainerName
  properties: {
    publicAccess: 'None'
  }
}

output lakeStorageId string = lakeStorage.id
output lakeStorageName string = lakeStorage.name
output lakeBlobEndpoint string = lakeStorage.properties.primaryEndpoints.blob
output lakeDfsEndpoint string = lakeStorage.properties.primaryEndpoints.dfs
output hostStorageId string = hostStorage.id
output hostStorageName string = hostStorage.name
output hostBlobEndpoint string = hostStorage.properties.primaryEndpoints.blob
output deploymentContainerName string = deploymentContainer.name
