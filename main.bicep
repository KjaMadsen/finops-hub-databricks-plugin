targetScope = 'subscription'

metadata name = 'FinOps Hub Databricks Analytics Plugin (Standalone)'
metadata description = 'Subscription-scoped entrypoint that deploys the Azure Databricks analytics plugin alongside or after one or more existing FinOps Hub instances.'

@description('Optional. Azure region for the resource group and Databricks analytics plugin.')
param location string = 'swedencentral'

@description('Optional. Resource group dedicated to the FinOps Hub Databricks analytics plugin.')
param resourceGroupName string = 'rg-finops-hub-databricks-${location}'

@description('Optional. Name of the Azure Databricks workspace.')
@minLength(3)
@maxLength(64)
param workspaceName string = 'dbw-finops-hub-${location}'

@description('Required. Resource IDs of one or more existing FinOps Hub ADLS Gen2 storage accounts.')
@minLength(1)
param finopsHubStorageAccountResourceIds string[]

@description('Optional. Address space for the plugin Virtual Network.')
param vnetAddressPrefix string = '10.20.32.0/23'

@description('Optional. Delegated public/host subnet CIDR for Azure Databricks.')
param publicSubnetPrefix string = '10.20.32.0/25'

@description('Optional. Delegated private/container subnet CIDR for Azure Databricks.')
param privateSubnetPrefix string = '10.20.32.128/25'

@description('Optional. Private Endpoint subnet CIDR for storage Private Link endpoints.')
param privateEndpointSubnetPrefix string = '10.20.33.0/26'

@description('Optional. Existing Network Security Group resource ID to preserve Databricks-managed security rules on subsequent deployments.')
param existingNsgResourceId string = ''

@description('Optional. Deploy a dedicated NAT Gateway and Standard Public IP for Databricks subnets.')
param enableNatGateway bool = false

@description('Optional. Existing route table resource ID to associate with Databricks subnets when routing egress through a hub firewall.')
param databricksSubnetRouteTableResourceId string = ''

@description('Optional. Deploy Private Endpoints (dfs and blob) to every attached FinOps Hub storage account.')
param enableFinopsStoragePrivateEndpoints bool = true

@description('Optional. Deploy Private Endpoints (databricks_ui_api and optionally browser_authentication) for private workspace access from peered hub/jump networks.')
param enableWorkspacePrivateEndpoints bool = false

@description('Optional. Include the regional browser_authentication Private Endpoint when enableWorkspacePrivateEndpoints is true.')
param enableBrowserAuthPrivateEndpoint bool = true

@description('Optional. Existing Private DNS zone resource ID for privatelink.azuredatabricks.net when peered to a hub VNet.')
param existingDatabricksPrivateDnsZoneResourceId string = ''

@description('Optional. Existing Private DNS zone resource ID for privatelink.blob.core.windows.net when peered to a hub VNet.')
param existingBlobPrivateDnsZoneResourceId string = ''

@description('Optional. Existing Private DNS zone resource ID for privatelink.dfs.core.windows.net when peered to a hub VNet.')
param existingDfsPrivateDnsZoneResourceId string = ''

@description('Optional. Hub Virtual Network resource ID for optional VNet peering.')
param hubVirtualNetworkResourceId string = ''

@description('Optional. Log Analytics workspace resource ID for Azure Databricks diagnostic logs.')
param logAnalyticsWorkspaceResourceId string = ''

@description('Optional. Control-plane network access setting for the Databricks workspace.')
@allowed([
  'Enabled'
  'Disabled'
])
param workspacePublicNetworkAccess string = 'Enabled'

@description('Optional. Tags applied to the resource group and all plugin resources.')
param tags { *: string } = {
  workload: 'finops-hub-databricks'
  environment: 'platform'
  managedBy: 'bicep'
}

module rg 'br/public:avm/res/resources/resource-group:0.4.4' = {
  params: {
    name: resourceGroupName
    location: location
    tags: tags
    enableTelemetry: false
  }
}

module plugin 'modules/plugin.bicep' = {
  scope: resourceGroup(resourceGroupName)
  dependsOn: [rg]
  params: {
    workspaceName: workspaceName
    location: location
    finopsHubStorageAccountResourceIds: finopsHubStorageAccountResourceIds
    vnetAddressPrefix: vnetAddressPrefix
    publicSubnetPrefix: publicSubnetPrefix
    privateSubnetPrefix: privateSubnetPrefix
    privateEndpointSubnetPrefix: privateEndpointSubnetPrefix
    existingNsgResourceId: existingNsgResourceId
    enableNatGateway: enableNatGateway
    databricksSubnetRouteTableResourceId: databricksSubnetRouteTableResourceId
    enableFinopsStoragePrivateEndpoints: enableFinopsStoragePrivateEndpoints
    enableWorkspacePrivateEndpoints: enableWorkspacePrivateEndpoints
    enableBrowserAuthPrivateEndpoint: enableBrowserAuthPrivateEndpoint
    existingDatabricksPrivateDnsZoneResourceId: existingDatabricksPrivateDnsZoneResourceId
    existingBlobPrivateDnsZoneResourceId: existingBlobPrivateDnsZoneResourceId
    existingDfsPrivateDnsZoneResourceId: existingDfsPrivateDnsZoneResourceId
    hubVirtualNetworkResourceId: hubVirtualNetworkResourceId
    logAnalyticsWorkspaceResourceId: logAnalyticsWorkspaceResourceId
    workspacePublicNetworkAccess: workspacePublicNetworkAccess
    tags: tags
  }
}

output resourceGroupName string = rg.outputs.name
output workspaceName string = plugin.outputs.workspaceName
output workspaceResourceId string = plugin.outputs.workspaceResourceId
output workspaceUrl string = plugin.outputs.workspaceUrl
output databricksWorkspaceId string = plugin.outputs.databricksWorkspaceId
output managedResourceGroupName string = plugin.outputs.managedResourceGroupName
output managedStorageAccountName string = plugin.outputs.managedStorageAccountName
output accessConnectorName string = plugin.outputs.accessConnectorName
output accessConnectorResourceId string = plugin.outputs.accessConnectorResourceId
output accessConnectorPrincipalId string = plugin.outputs.accessConnectorPrincipalId
output virtualNetworkResourceId string = plugin.outputs.virtualNetworkResourceId
output finopsHubStorageAccountNames string[] = plugin.outputs.finopsHubStorageAccountNames
