using '../../main.bicep'

param location = 'swedencentral'
param resourceGroupName = 'rg-finops-hub-databricks-swedencentral'
param workspaceName = 'dbw-finops-hub-swedencentral'

param finopsHubStorageAccountResourceIds = [
  '/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-finops-hub/providers/Microsoft.Storage/storageAccounts/finopshubstorage001'
]

// Hub VNet peering & centralized Azure Landing Zone Private DNS zones (enables private Jump Server access):
param hubVirtualNetworkResourceId = '/subscriptions/11111111-1111-1111-1111-111111111111/resourceGroups/rg-hub-swedencentral/providers/Microsoft.Network/virtualNetworks/vnet-hub-swedencentral'
param enableWorkspacePrivateEndpoints = true
param enableBrowserAuthPrivateEndpoint = true
param existingDatabricksPrivateDnsZoneResourceId = '/subscriptions/11111111-1111-1111-1111-111111111111/resourceGroups/rg-hub-dns-swedencentral/providers/Microsoft.Network/privateDnsZones/privatelink.azuredatabricks.net'
param existingBlobPrivateDnsZoneResourceId = '/subscriptions/11111111-1111-1111-1111-111111111111/resourceGroups/rg-hub-dns-swedencentral/providers/Microsoft.Network/privateDnsZones/privatelink.blob.core.windows.net'
param existingDfsPrivateDnsZoneResourceId = '/subscriptions/11111111-1111-1111-1111-111111111111/resourceGroups/rg-hub-dns-swedencentral/providers/Microsoft.Network/privateDnsZones/privatelink.dfs.core.windows.net'
param logAnalyticsWorkspaceResourceId = '/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-management-swedencentral/providers/Microsoft.OperationalInsights/workspaces/law-management-swedencentral'
param existingNsgResourceId = readEnvironmentVariable('DBX_EXISTING_NSG_ID', '')

param tags = {
  environment: 'platform'
  workload: 'finops-hub-databricks'
  managedBy: 'bicep'
}
