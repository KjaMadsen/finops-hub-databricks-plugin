targetScope = 'resourceGroup'

metadata name = 'Co-deployed FinOps Hub + Azure Databricks Analytics Plugin'
metadata description = 'Example deploying a FinOps Hub and attaching the Azure Databricks analytics plugin in a single Bicep deployment.'

@description('Optional. Name of the FinOps hub.')
param hubName string = 'finops-hub'

@description('Optional. Azure region for all resources.')
param location string = resourceGroup().location

@description('Optional. Subscription or billing scope resource IDs for managed Cost Management exports.')
param exportScopes string[] = []

@description('Optional. Deploy the Azure Databricks analytics plugin alongside the FinOps hub.')
param enableDatabricksAnalytics bool = true

@description('Optional. Log Analytics workspace resource ID for Databricks diagnostic logs.')
param logAnalyticsWorkspaceResourceId string = ''

@description('Optional. Tags applied to all resources.')
param tags { *: string } = {
  environment: 'platform'
  workload: 'finops-hub'
}

module finopsHub 'br/public:avm/ptn/finops-toolkit/finops-hub:0.1.2' = {
  params: {
    hubName: hubName
    location: location
    exportScopes: exportScopes
    tags: tags
    enableTelemetry: false
  }
}

module databricksAnalytics '../../modules/plugin.bicep' = if (enableDatabricksAnalytics) {
  params: {
    workspaceName: 'dbw-${hubName}-${location}'
    location: location
    finopsHubStorageAccountResourceIds: [
      finopsHub.outputs.storageAccountId
    ]
    logAnalyticsWorkspaceResourceId: logAnalyticsWorkspaceResourceId
    tags: union(
      {
        workload: 'finops-hub-databricks'
        managedBy: 'bicep'
      },
      tags
    )
  }
}

output finopsHubStorageAccountId string = finopsHub.outputs.storageAccountId
output finopsHubStorageAccountName string = finopsHub.outputs.storageAccountName
output databricksWorkspaceUrl string = enableDatabricksAnalytics ? databricksAnalytics!.outputs.workspaceUrl : ''
