using './main.bicep'

param location = 'swedencentral'
param resourceGroupName = 'rg-finops-hub-databricks-swedencentral'
param workspaceName = 'dbw-finops-hub-swedencentral'

// Replace with one or more existing FinOps Hub ADLS Gen2 storage account resource IDs:
param finopsHubStorageAccountResourceIds = [
  '/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-finops-hub/providers/Microsoft.Storage/storageAccounts/finopshubstorage001'
]

// Optional: set when peering to a hub VNet with centralized Azure Landing Zone Private DNS zones:
param hubVirtualNetworkResourceId = ''
param enableWorkspacePrivateEndpoints = false
param enableBrowserAuthPrivateEndpoint = true
param existingDatabricksPrivateDnsZoneResourceId = ''
param existingBlobPrivateDnsZoneResourceId = ''
param existingDfsPrivateDnsZoneResourceId = ''
param logAnalyticsWorkspaceResourceId = ''
param existingNsgResourceId = readEnvironmentVariable('DBX_EXISTING_NSG_ID', '')

param tags = {
  environment: 'platform'
  workload: 'finops-hub-databricks'
  managedBy: 'bicep'
}
