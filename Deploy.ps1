#requires -Version 7.0
[CmdletBinding()]
param(
    [switch]$Apply,
    [switch]$InitializeAnalytics,
    [switch]$EnableDailySchedule,
    [switch]$StopWarehouseAfterVerify,
    [string]$SubscriptionId = '',
    [string]$TenantId = '',
    [string]$Location = 'swedencentral',
    [string]$ResourceGroupName = '',
    [string]$DeploymentName = 'finops-databricks-plugin',
    [string]$ParameterFile = (Join-Path $PSScriptRoot 'main.bicepparam')
)

$ErrorActionPreference = 'Stop'

function Get-VerifiedContext {
    $contextJson = & az account show --output json
    if ($LASTEXITCODE -ne 0) {
        throw 'Azure CLI sign-in is required. Run: az login'
    }
    $ctx = $contextJson | ConvertFrom-Json
    if ($TenantId -and $ctx.tenantId -ne $TenantId) {
        throw "Active Azure tenant '$($ctx.tenantId)' does not match requested -TenantId '$TenantId'."
    }
    return $ctx
}

function Invoke-Azure {
    param([string[]]$Arguments)

    $null = Get-VerifiedContext
    $result = & az @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "Azure command failed: $($Arguments[0..2] -join ' ')"
    }
    return $result
}

$activeContext = Get-VerifiedContext
if (-not $SubscriptionId) { $SubscriptionId = $activeContext.id }
if (-not $TenantId) { $TenantId = $activeContext.tenantId }
if (-not $ResourceGroupName) { $ResourceGroupName = "rg-finops-hub-databricks-$Location" }

$previousNsgEnv = [Environment]::GetEnvironmentVariable('DBX_EXISTING_NSG_ID', 'Process')
try {
    $existingRgs = Invoke-Azure -Arguments @(
        'group', 'exists',
        '--subscription', $SubscriptionId,
        '--name', $ResourceGroupName
    )
    if ($existingRgs -eq 'true') {
        $existingNsgs = Invoke-Azure -Arguments @(
            'resource', 'list',
            '--subscription', $SubscriptionId,
            '--resource-group', $ResourceGroupName,
            '--resource-type', 'Microsoft.Network/networkSecurityGroups',
            '--output', 'json'
        ) | ConvertFrom-Json
        $targetNsg = $existingNsgs | Where-Object name -eq "nsg-finops-databricks-$Location" | Select-Object -First 1
        $env:DBX_EXISTING_NSG_ID = $targetNsg.id ?? ''
        if ($env:DBX_EXISTING_NSG_ID) {
            Write-Host "Preserving existing Databricks-delegated NSG: $($env:DBX_EXISTING_NSG_ID)"
        }
    } else {
        $env:DBX_EXISTING_NSG_ID = ''
    }

    Write-Host "Running subscription what-if for '$DeploymentName' in subscription '$SubscriptionId'..."
    Invoke-Azure -Arguments @(
        'deployment', 'sub', 'what-if',
        '--subscription', $SubscriptionId,
        '--location', $Location,
        '--name', "$DeploymentName-preview",
        '--parameters', $ParameterFile
    )

    if (-not $Apply) {
        Write-Host 'Preview completed. Re-run with -Apply (and optionally -InitializeAnalytics) to deploy.'
        return
    }

    $paramContent = Get-Content -Raw -LiteralPath $ParameterFile
    if ($existingRgs -eq 'true' -and $paramContent -match "existingBlobPrivateDnsZoneResourceId\s*=\s*'/subscriptions/") {
        $existingPes = Invoke-Azure -Arguments @(
            'network', 'private-endpoint', 'list',
            '--subscription', $SubscriptionId,
            '--resource-group', $ResourceGroupName,
            '--output', 'json'
        ) | ConvertFrom-Json
        foreach ($pe in $existingPes) {
            $groups = Invoke-Azure -Arguments @(
                'network', 'private-endpoint', 'dns-zone-group', 'list',
                '--subscription', $SubscriptionId,
                '--resource-group', $ResourceGroupName,
                '--endpoint-name', $pe.name,
                '--output', 'json'
            ) | ConvertFrom-Json
            foreach ($grp in $groups) {
                if ($grp.privateDnsZoneConfigs.privateDnsZoneId -match "/resourceGroups/$ResourceGroupName/") {
                    Write-Host "Removing legacy local privateDnsZoneGroup '$($grp.name)' on '$($pe.name)' before repointing to centralized hub zone..."
                    Invoke-Azure -Arguments @(
                        'network', 'private-endpoint', 'dns-zone-group', 'delete',
                        '--subscription', $SubscriptionId,
                        '--resource-group', $ResourceGroupName,
                        '--endpoint-name', $pe.name,
                        '--name', $grp.name
                    ) | Out-Null
                }
            }
        }

        $localZones = Invoke-Azure -Arguments @(
            'resource', 'list',
            '--subscription', $SubscriptionId,
            '--resource-group', $ResourceGroupName,
            '--resource-type', 'Microsoft.Network/privateDnsZones',
            '--output', 'json'
        ) | ConvertFrom-Json
        foreach ($z in ($localZones | Where-Object { $_.name -in @('privatelink.blob.core.windows.net', 'privatelink.dfs.core.windows.net') })) {
            Write-Host "Removing legacy local Private DNS zone '$($z.name)' in '$ResourceGroupName' before linking centralized hub zone..."
            $zoneLinks = Invoke-Azure -Arguments @(
                'network', 'private-dns', 'link', 'vnet', 'list',
                '--subscription', $SubscriptionId,
                '--resource-group', $ResourceGroupName,
                '--zone-name', $z.name,
                '--output', 'json'
            ) | ConvertFrom-Json
            foreach ($lnk in $zoneLinks) {
                Invoke-Azure -Arguments @(
                    'network', 'private-dns', 'link', 'vnet', 'delete',
                    '--subscription', $SubscriptionId,
                    '--resource-group', $ResourceGroupName,
                    '--zone-name', $z.name,
                    '--name', $lnk.name,
                    '--yes'
                ) | Out-Null
            }
            Invoke-Azure -Arguments @(
                'network', 'private-dns', 'zone', 'delete',
                '--subscription', $SubscriptionId,
                '--resource-group', $ResourceGroupName,
                '--name', $z.name,
                '--yes'
            ) | Out-Null
        }
    }

    Write-Host "Deploying '$DeploymentName' to subscription '$SubscriptionId'..."
    $deployJson = Invoke-Azure -Arguments @(
        'deployment', 'sub', 'create',
        '--subscription', $SubscriptionId,
        '--location', $Location,
        '--name', $DeploymentName,
        '--parameters', $ParameterFile,
        '--output', 'json'
    )

    $deployment = $deployJson | ConvertFrom-Json -Depth 30
    Write-Host "Infrastructure deployment state: $($deployment.properties.provisioningState)"

    if ($InitializeAnalytics) {
        $initScript = Join-Path $PSScriptRoot 'Initialize-DatabricksAnalytics.ps1'
        & $initScript `
            -TenantId $TenantId `
            -SubscriptionId $SubscriptionId `
            -DeploymentName $DeploymentName `
            -EnableDailySchedule:$EnableDailySchedule `
            -StopWarehouseAfterVerify:$StopWarehouseAfterVerify
    }
} finally {
    [Environment]::SetEnvironmentVariable('DBX_EXISTING_NSG_ID', $previousNsgEnv, 'Process')
}
