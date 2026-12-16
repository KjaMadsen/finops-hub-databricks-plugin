targetScope = 'resourceGroup'

metadata name = 'FinOps Hub Databricks Analytics Plugin'
metadata description = 'Deploys an Azure Databricks analytics workspace, VNet injection with NAT Gateway, Private Endpoints, Private DNS zones, Access Connector managed identity, and least-privilege Storage Blob Data Reader access to one or more FinOps Hub ADLS Gen2 storage accounts.'

@description('Optional. Name of the Azure Databricks workspace.')
@minLength(3)
@maxLength(64)
param workspaceName string = 'dbw-finops-hub-${location}'

@description('Optional. Azure region for all regional plugin resources.')
param location string = resourceGroup().location

@description('Required. Resource IDs of one or more FinOps Hub ADLS Gen2 storage accounts to attach for read-only cost ingestion.')
@minLength(1)
param finopsHubStorageAccountResourceIds string[]

@description('Optional. Name of the plugin Virtual Network.')
param vnetName string = 'vnet-finops-databricks-${location}'

@description('Optional. Address space for the plugin Virtual Network.')
param vnetAddressPrefix string = '10.20.32.0/23'

@description('Optional. Delegated public/host subnet CIDR for Azure Databricks.')
param publicSubnetPrefix string = '10.20.32.0/25'

@description('Optional. Delegated private/container subnet CIDR for Azure Databricks.')
param privateSubnetPrefix string = '10.20.32.128/25'

@description('Optional. Private Endpoint subnet CIDR for storage and workspace Private Link endpoints.')
param privateEndpointSubnetPrefix string = '10.20.33.0/26'

@description('Optional. Existing Network Security Group resource ID to preserve Databricks-managed security rules on subsequent deployments.')
param existingNsgResourceId string = ''

@description('Optional. Deploy a dedicated NAT Gateway and Standard Public IP for Databricks subnets. Default is false to avoid creating Public IPs outside Connectivity subscriptions and reduce fixed monthly cost.')
param enableNatGateway bool = false

@description('Optional. Existing route table resource ID to associate with Databricks subnets when routing egress through a hub firewall.')
param databricksSubnetRouteTableResourceId string = ''

@description('Optional. Deploy Private Endpoints (dfs and blob) to every attached FinOps Hub storage account. Required when storage publicNetworkAccess is Disabled.')
param enableFinopsStoragePrivateEndpoints bool = true

@description('Optional. Deploy Private Endpoints (databricks_ui_api and optionally browser_authentication) for private workspace access from peered hub/jump networks.')
param enableWorkspacePrivateEndpoints bool = false

@description('Optional. Include the regional browser_authentication Private Endpoint when enableWorkspacePrivateEndpoints is true. Set to false if another workspace in the same region already registered pl-auth in privatelink.azuredatabricks.net.')
param enableBrowserAuthPrivateEndpoint bool = true

@description('Optional. Existing Private DNS zone resource ID for privatelink.azuredatabricks.net when peered to a hub VNet. Leave empty to create a VNet-linked Private DNS zone in this resource group when workspace Private Endpoints are enabled.')
param existingDatabricksPrivateDnsZoneResourceId string = ''

@description('Optional. Existing Private DNS zone resource ID for privatelink.blob.core.windows.net when peered to a hub VNet. Leave empty to create a VNet-linked Private DNS zone in this resource group.')
param existingBlobPrivateDnsZoneResourceId string = ''

@description('Optional. Existing Private DNS zone resource ID for privatelink.dfs.core.windows.net when peered to a hub VNet. Leave empty to create a VNet-linked Private DNS zone in this resource group.')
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

@description('Optional. Tags applied to all deployed resources.')
param tags { *: string } = {
  workload: 'finops-hub-databricks'
  environment: 'platform'
  managedBy: 'bicep'
}

var storageBlobDataReaderRoleId = '2a2b9908-6ea1-4ae2-8e65-a410df84e7d1'
var readerRoleId = 'acdd72a7-3385-48ef-bd42-f606fba81ae7'
var natGatewayName = 'ng-finops-databricks-${location}'
var nsgName = 'nsg-finops-databricks-${location}'
var accessConnectorName = 'ac-${workspaceName}'
var managedStorageAccountName = take('dbws${uniqueString(resourceGroup().id, workspaceName)}', 24)
var deployNsg = empty(existingNsgResourceId)
var deployLocalBlobDnsZone = empty(existingBlobPrivateDnsZoneResourceId)
var deployLocalDfsDnsZone = empty(existingDfsPrivateDnsZoneResourceId)
var deployLocalDatabricksDnsZone = enableWorkspacePrivateEndpoints && empty(existingDatabricksPrivateDnsZoneResourceId)
var disableDatabricksSubnetDefaultOutbound = enableNatGateway || !empty(databricksSubnetRouteTableResourceId)

module nsg 'br/public:avm/res/network/network-security-group:0.5.3' = if (deployNsg) {
  params: {
    name: nsgName
    location: location
    securityRules: []
    tags: tags
    enableTelemetry: false
  }
}

var effectiveNsgResourceId = deployNsg ? nsg!.outputs.resourceId : existingNsgResourceId

module natPublicIp 'br/public:avm/res/network/public-ip-address:0.13.0' = if (enableNatGateway) {
  params: {
    name: 'pip-${natGatewayName}'
    location: location
    availabilityZones: [
      1
      2
      3
    ]
    publicIPAddressVersion: 'IPv4'
    publicIPAllocationMethod: 'Static'
    skuName: 'Standard'
    tags: tags
    enableTelemetry: false
  }
}

module natGateway 'br/public:avm/res/network/nat-gateway:2.1.1' = if (enableNatGateway) {
  params: {
    name: natGatewayName
    location: location
    availabilityZone: -1
    idleTimeoutInMinutes: 10
    publicIpResourceIds: [
      natPublicIp!.outputs.resourceId
    ]
    tags: tags
    enableTelemetry: false
  }
}

module vnet 'br/public:avm/res/network/virtual-network:0.10.2' = {
  params: {
    name: vnetName
    location: location
    addressPrefixes: [
      vnetAddressPrefix
    ]
    subnets: [
      {
        name: 'snet-databricks-public'
        addressPrefix: publicSubnetPrefix
        delegation: 'Microsoft.Databricks/workspaces'
        networkSecurityGroupResourceId: effectiveNsgResourceId
        natGatewayResourceId: enableNatGateway ? natGateway!.outputs.resourceId : null
        routeTableResourceId: !empty(databricksSubnetRouteTableResourceId) ? databricksSubnetRouteTableResourceId : null
        defaultOutboundAccess: !disableDatabricksSubnetDefaultOutbound
      }
      {
        name: 'snet-databricks-private'
        addressPrefix: privateSubnetPrefix
        delegation: 'Microsoft.Databricks/workspaces'
        networkSecurityGroupResourceId: effectiveNsgResourceId
        natGatewayResourceId: enableNatGateway ? natGateway!.outputs.resourceId : null
        routeTableResourceId: !empty(databricksSubnetRouteTableResourceId) ? databricksSubnetRouteTableResourceId : null
        defaultOutboundAccess: !disableDatabricksSubnetDefaultOutbound
      }
      {
        name: 'snet-private-endpoints'
        addressPrefix: privateEndpointSubnetPrefix
        privateEndpointNetworkPolicies: 'Disabled'
        defaultOutboundAccess: false
      }
    ]
    peerings: !empty(hubVirtualNetworkResourceId)
      ? [
          {
            name: 'peer-${vnetName}-${last(split(hubVirtualNetworkResourceId, '/'))}'
            remoteVirtualNetworkResourceId: hubVirtualNetworkResourceId
            allowForwardedTraffic: true
            allowVirtualNetworkAccess: true
            allowGatewayTransit: false
            useRemoteGateways: false
            doNotVerifyRemoteGateways: true
            remotePeeringEnabled: true
            remotePeeringName: 'peer-${last(split(hubVirtualNetworkResourceId, '/'))}-${vnetName}'
            remotePeeringAllowForwardedTraffic: true
            remotePeeringAllowVirtualNetworkAccess: true
            remotePeeringAllowGatewayTransit: false
            remotePeeringUseRemoteGateways: false
            remotePeeringDoNotVerifyRemoteGateways: true
          }
        ]
      : []
    tags: tags
    enableTelemetry: false
  }
}

module blobPrivateDnsZone 'br/public:avm/res/network/private-dns-zone:0.8.1' = if (deployLocalBlobDnsZone) {
  params: {
    name: 'privatelink.blob.${environment().suffixes.storage}'
    virtualNetworkLinks: [
      {
        name: 'link-${vnetName}-blob'
        virtualNetworkResourceId: vnet.outputs.resourceId
        registrationEnabled: false
      }
    ]
    tags: tags
    enableTelemetry: false
  }
}

module hubBlobDnsLink 'br/public:avm/res/network/private-dns-zone/virtual-network-link:0.1.0' = if (!deployLocalBlobDnsZone) {
  scope: resourceGroup(
    split(existingBlobPrivateDnsZoneResourceId, '/')[2],
    split(existingBlobPrivateDnsZoneResourceId, '/')[4]
  )
  params: {
    privateDnsZoneName: last(split(existingBlobPrivateDnsZoneResourceId, '/'))
    name: 'link-${vnetName}-blob'
    virtualNetworkResourceId: vnet.outputs.resourceId
    registrationEnabled: false
    tags: tags
    enableTelemetry: false
  }
}

module dfsPrivateDnsZone 'br/public:avm/res/network/private-dns-zone:0.8.1' = if (deployLocalDfsDnsZone) {
  params: {
    name: 'privatelink.dfs.${environment().suffixes.storage}'
    virtualNetworkLinks: [
      {
        name: 'link-${vnetName}-dfs'
        virtualNetworkResourceId: vnet.outputs.resourceId
        registrationEnabled: false
      }
    ]
    tags: tags
    enableTelemetry: false
  }
}

module hubDfsDnsLink 'br/public:avm/res/network/private-dns-zone/virtual-network-link:0.1.0' = if (!deployLocalDfsDnsZone) {
  scope: resourceGroup(
    split(existingDfsPrivateDnsZoneResourceId, '/')[2],
    split(existingDfsPrivateDnsZoneResourceId, '/')[4]
  )
  params: {
    privateDnsZoneName: last(split(existingDfsPrivateDnsZoneResourceId, '/'))
    name: 'link-${vnetName}-dfs'
    virtualNetworkResourceId: vnet.outputs.resourceId
    registrationEnabled: false
    tags: tags
    enableTelemetry: false
  }
}

module databricksPrivateDnsZone 'br/public:avm/res/network/private-dns-zone:0.8.1' = if (deployLocalDatabricksDnsZone) {
  params: {
    name: 'privatelink.azuredatabricks.net'
    virtualNetworkLinks: [
      {
        name: 'link-${vnetName}-databricks'
        virtualNetworkResourceId: vnet.outputs.resourceId
        registrationEnabled: false
      }
    ]
    tags: tags
    enableTelemetry: false
  }
}

module hubDatabricksDnsLink 'br/public:avm/res/network/private-dns-zone/virtual-network-link:0.1.0' = if (enableWorkspacePrivateEndpoints && !empty(existingDatabricksPrivateDnsZoneResourceId)) {
  scope: resourceGroup(
    split(existingDatabricksPrivateDnsZoneResourceId, '/')[2],
    split(existingDatabricksPrivateDnsZoneResourceId, '/')[4]
  )
  params: {
    privateDnsZoneName: last(split(existingDatabricksPrivateDnsZoneResourceId, '/'))
    name: 'link-${vnetName}-databricks'
    virtualNetworkResourceId: vnet.outputs.resourceId
    registrationEnabled: false
    tags: tags
    enableTelemetry: false
  }
}

var effectiveBlobPrivateDnsZoneId = deployLocalBlobDnsZone
  ? blobPrivateDnsZone!.outputs.resourceId
  : existingBlobPrivateDnsZoneResourceId

var effectiveDfsPrivateDnsZoneId = deployLocalDfsDnsZone
  ? dfsPrivateDnsZone!.outputs.resourceId
  : existingDfsPrivateDnsZoneResourceId

var effectiveDatabricksPrivateDnsZoneId = enableWorkspacePrivateEndpoints
  ? (deployLocalDatabricksDnsZone ? databricksPrivateDnsZone!.outputs.resourceId : existingDatabricksPrivateDnsZoneResourceId)
  : ''

module accessConnector 'br/public:avm/res/databricks/access-connector:0.4.3' = {
  params: {
    name: accessConnectorName
    location: location
    managedIdentities: {
      systemAssigned: true
    }
    tags: tags
    enableTelemetry: false
  }
}

module accessConnectorSelfReaderRbac 'br/public:avm/ptn/authorization/resource-role-assignment:0.1.2' = {
  params: {
    resourceId: accessConnector.outputs.resourceId
    principalId: accessConnector.outputs.?systemAssignedMIPrincipalId ?? ''
    principalType: 'ServicePrincipal'
    roleDefinitionId: readerRoleId
    roleName: 'Reader'
    description: 'Self-Reader role required by Unity Catalog when registering a Storage Credential in an existing metastore.'
    enableTelemetry: false
  }
}

module finopsStorageRbac 'br/public:avm/ptn/authorization/resource-role-assignment:0.1.2' = [
  for (storageAccountId, index) in finopsHubStorageAccountResourceIds: {
    scope: resourceGroup(split(storageAccountId, '/')[2], split(storageAccountId, '/')[4])
    params: {
      resourceId: storageAccountId
      principalId: accessConnector.outputs.?systemAssignedMIPrincipalId ?? ''
      principalType: 'ServicePrincipal'
      roleDefinitionId: storageBlobDataReaderRoleId
      roleName: 'Storage Blob Data Reader'
      description: 'Read-only FinOps Hub cost export and ingestion access for Azure Databricks Access Connector.'
      enableTelemetry: false
    }
  }
]

@batchSize(1)
module finopsStorageDfsPrivateEndpoints 'br/public:avm/res/network/private-endpoint:0.12.2' = [
  for (storageAccountId, index) in finopsHubStorageAccountResourceIds: if (enableFinopsStoragePrivateEndpoints) {
    params: {
      name: 'pep-${last(split(storageAccountId, '/'))}-dfs'
      location: location
      subnetResourceId: vnet.outputs.subnetResourceIds[2]
      privateLinkServiceConnections: [
        {
          name: 'plsc-${last(split(storageAccountId, '/'))}-dfs'
          properties: {
            privateLinkServiceId: storageAccountId
            groupIds: [
              'dfs'
            ]
          }
        }
      ]
      privateDnsZoneGroup: {
        privateDnsZoneGroupConfigs: [
          {
            name: 'privatelink-dfs-core-windows-net'
            privateDnsZoneResourceId: effectiveDfsPrivateDnsZoneId
          }
        ]
      }
      tags: tags
      enableTelemetry: false
    }
  }
]

@batchSize(1)
module finopsStorageBlobPrivateEndpoints 'br/public:avm/res/network/private-endpoint:0.12.2' = [
  for (storageAccountId, index) in finopsHubStorageAccountResourceIds: if (enableFinopsStoragePrivateEndpoints) {
    params: {
      name: 'pep-${last(split(storageAccountId, '/'))}-blob'
      location: location
      subnetResourceId: vnet.outputs.subnetResourceIds[2]
      privateLinkServiceConnections: [
        {
          name: 'plsc-${last(split(storageAccountId, '/'))}-blob'
          properties: {
            privateLinkServiceId: storageAccountId
            groupIds: [
              'blob'
            ]
          }
        }
      ]
      privateDnsZoneGroup: {
        privateDnsZoneGroupConfigs: [
          {
            name: 'privatelink-blob-core-windows-net'
            privateDnsZoneResourceId: effectiveBlobPrivateDnsZoneId
          }
        ]
      }
      tags: tags
      enableTelemetry: false
    }
  }
]

var workspacePrivateEndpointDefinitions = concat(
  enableWorkspacePrivateEndpoints
    ? [
        {
          name: 'pep-${workspaceName}-ui-api'
          privateLinkServiceConnectionName: 'plsc-${workspaceName}-ui-api'
          service: 'databricks_ui_api'
          subnetResourceId: vnet.outputs.subnetResourceIds[2]
          location: location
          privateDnsZoneGroup: {
            privateDnsZoneGroupConfigs: [
              {
                name: 'privatelink-azuredatabricks-net'
                privateDnsZoneResourceId: effectiveDatabricksPrivateDnsZoneId
              }
            ]
          }
        }
      ]
    : [],
  enableWorkspacePrivateEndpoints && enableBrowserAuthPrivateEndpoint
    ? [
        {
          name: 'pep-${workspaceName}-browser-auth'
          privateLinkServiceConnectionName: 'plsc-${workspaceName}-browser-auth'
          service: 'browser_authentication'
          subnetResourceId: vnet.outputs.subnetResourceIds[2]
          location: location
          privateDnsZoneGroup: {
            privateDnsZoneGroupConfigs: [
              {
                name: 'privatelink-azuredatabricks-net'
                privateDnsZoneResourceId: effectiveDatabricksPrivateDnsZoneId
              }
            ]
          }
        }
      ]
    : []
)

module workspace 'br/public:avm/res/databricks/workspace:0.12.1' = {
  params: {
    name: workspaceName
    location: location
    skuName: 'premium'
    disablePublicIp: true
    customVirtualNetworkResourceId: vnet.outputs.resourceId
    customPublicSubnetName: 'snet-databricks-public'
    customPrivateSubnetName: 'snet-databricks-private'
    publicNetworkAccess: workspacePublicNetworkAccess
    privateEndpoints: workspacePrivateEndpointDefinitions
    privateStorageAccount: 'Enabled'
    accessConnectorResourceId: accessConnector.outputs.resourceId
    storageAccountName: managedStorageAccountName
    storageAccountSkuName: 'Standard_LRS'
    storageAccountPrivateEndpoints: [
      {
        name: 'pep-${managedStorageAccountName}-blob'
        privateLinkServiceConnectionName: 'plsc-${managedStorageAccountName}-blob'
        service: 'blob'
        subnetResourceId: vnet.outputs.subnetResourceIds[2]
        location: location
        privateDnsZoneGroup: {
          privateDnsZoneGroupConfigs: [
            {
              name: 'privatelink-blob-core-windows-net'
              privateDnsZoneResourceId: effectiveBlobPrivateDnsZoneId
            }
          ]
        }
      }
      {
        name: 'pep-${managedStorageAccountName}-dfs'
        privateLinkServiceConnectionName: 'plsc-${managedStorageAccountName}-dfs'
        service: 'dfs'
        subnetResourceId: vnet.outputs.subnetResourceIds[2]
        location: location
        privateDnsZoneGroup: {
          privateDnsZoneGroupConfigs: [
            {
              name: 'privatelink-dfs-core-windows-net'
              privateDnsZoneResourceId: effectiveDfsPrivateDnsZoneId
            }
          ]
        }
      }
    ]
    defaultCatalog: {
      initialType: 'UnityCatalog'
    }
    diagnosticSettings: !empty(logAnalyticsWorkspaceResourceId)
      ? [
          {
            name: 'diag-${workspaceName}'
            workspaceResourceId: logAnalyticsWorkspaceResourceId
          }
        ]
      : []
    tags: tags
    enableTelemetry: false
  }
}

output workspaceName string = workspace.outputs.name
output workspaceResourceId string = workspace.outputs.resourceId
output workspaceUrl string = workspace.outputs.workspaceUrl
output databricksWorkspaceId string = workspace.outputs.workspaceResourceId
output managedResourceGroupName string = workspace.outputs.managedResourceGroupName
output managedStorageAccountName string = workspace.outputs.storageAccountName
output accessConnectorName string = accessConnector.outputs.name
output accessConnectorResourceId string = accessConnector.outputs.resourceId
output accessConnectorPrincipalId string = accessConnector.outputs.?systemAssignedMIPrincipalId ?? ''
output virtualNetworkResourceId string = vnet.outputs.resourceId
output privateEndpointSubnetResourceId string = vnet.outputs.subnetResourceIds[2]
output finopsHubStorageAccountNames string[] = [
  for storageAccountId in finopsHubStorageAccountResourceIds: last(split(storageAccountId, '/'))
]
