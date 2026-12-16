using '../../main.bicep'

param location = 'swedencentral'
param resourceGroupName = 'rg-finops-hub-databricks-swedencentral'
param workspaceName = 'dbw-finops-hub-swedencentral'

param finopsHubStorageAccountResourceIds = [
  '/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-finops-hub/providers/Microsoft.Storage/storageAccounts/finopshubstorage001'
]

param existingNsgResourceId = readEnvironmentVariable('DBX_EXISTING_NSG_ID', '')

param tags = {
  environment: 'platform'
  workload: 'finops-hub-databricks'
  managedBy: 'bicep'
}
