using './main.bicep'

// Example deployment parameters for ChronosLedger.
// Never put passwords, keys, or connection strings in this file.
// Pass sqlAdministratorLoginPassword, adminPrincipalId, and optional clientIpAddress at deploy time.

param location = 'centralindia'
param projectPrefix = 'chronos'
param serviceBusSku = 'Basic'
param processingQueueName = 'chronos-processing'
param maxDeliveryCount = 5
param functionInstanceMemoryMB = 2048
param bronzeColdTierDays = 30
param bronzeExpireDays = 90
param bronzeContainerName = 'bronze'
param silverContainerName = 'silver'
param goldContainerName = 'gold'
param quarantineContainerName = 'quarantine'
param controlContainerName = 'control'
