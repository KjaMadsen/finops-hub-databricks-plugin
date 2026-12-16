#requires -Version 7.0
[CmdletBinding()]
param(
    [string]$TenantId = '',
    [string]$SubscriptionId = '',
    [string]$DeploymentName = 'finops-databricks-plugin',
    [string]$WorkspaceUrl = '',
    [string]$WorkspaceResourceId = '',
    [string]$AccessConnectorResourceId = '',
    [string[]]$FinopsHubStorageAccountIds = @(),
    [string]$PrimaryStorageAccountName = '',
    [string]$CatalogName = 'auto',
    [string]$SchemaName = 'finops_hub',
    [switch]$EnableDailySchedule,
    [switch]$StopWarehouseAfterVerify
)

$ErrorActionPreference = 'Stop'

function Get-VerifiedContext {
    $ctxJson = & az account show --output json
    if ($LASTEXITCODE -ne 0) {
        throw 'Azure CLI sign-in is required. Run: az login'
    }
    $ctx = $ctxJson | ConvertFrom-Json
    if ($TenantId -and $ctx.tenantId -ne $TenantId) {
        throw "Active Azure context (tenant=$($ctx.tenantId)) does not match requested -TenantId '$TenantId'."
    }
    return $ctx
}

$activeContext = Get-VerifiedContext
if (-not $TenantId) { $TenantId = $activeContext.tenantId }
if (-not $SubscriptionId) { $SubscriptionId = $activeContext.id }

if (-not $WorkspaceUrl -or -not $WorkspaceResourceId -or -not $AccessConnectorResourceId -or $FinopsHubStorageAccountIds.Count -eq 0) {
    Write-Host "Resolving plugin outputs from subscription deployment '$DeploymentName'..."
    $depJson = & az deployment sub show --subscription $SubscriptionId --name $DeploymentName --output json
    if ($LASTEXITCODE -ne 0) {
        throw "Could not resolve deployment '$DeploymentName' in subscription '$SubscriptionId'. Provide -WorkspaceUrl, -WorkspaceResourceId, -AccessConnectorResourceId, and -FinopsHubStorageAccountIds explicitly, or run Deploy.ps1 -Apply first."
    }
    $dep = $depJson | ConvertFrom-Json -Depth 30
    $outputs = $dep.properties.outputs
    if (-not $WorkspaceUrl) { $WorkspaceUrl = $outputs.workspaceUrl.value }
    if (-not $WorkspaceResourceId) { $WorkspaceResourceId = $outputs.workspaceResourceId.value }
    if (-not $AccessConnectorResourceId) { $AccessConnectorResourceId = $outputs.accessConnectorResourceId.value }

    if ($FinopsHubStorageAccountIds.Count -eq 0) {
        $paramIds = $dep.properties.parameters.finopsHubStorageAccountResourceIds.value
        if ($paramIds) {
            $FinopsHubStorageAccountIds = @($paramIds)
        }
    }
}

$baseUri = if ($WorkspaceUrl -match '^https://') { $WorkspaceUrl.TrimEnd('/') } else { "https://$($WorkspaceUrl.TrimEnd('/'))" }
Write-Host "Target Databricks Workspace: $baseUri"
Write-Host "Access Connector: $AccessConnectorResourceId"

$tokenArgs = @('account', 'get-access-token', '--resource', '2ff814a6-3304-4ab8-85cb-cd0e6f879c1d', '--query', 'accessToken', '--output', 'tsv')
if ($activeContext.user.type -eq 'user' -and $TenantId) {
    $tokenArgs += @('--tenant', $TenantId)
}
$dbxToken = & az @tokenArgs
if ($LASTEXITCODE -ne 0 -or -not $dbxToken) {
    throw 'Failed to acquire Microsoft Entra ID token for Azure Databricks.'
}

$headers = @{
    Authorization  = "Bearer $dbxToken"
    'Content-Type' = 'application/json'
}
if ($WorkspaceResourceId) {
    $headers['X-Databricks-Azure-Workspace-Resource-Id'] = $WorkspaceResourceId
}
$armTokenArgs = @('account', 'get-access-token', '--resource', 'https://management.core.windows.net/', '--query', 'accessToken', '--output', 'tsv')
if ($activeContext.user.type -eq 'user' -and $TenantId) {
    $armTokenArgs += @('--tenant', $TenantId)
}
$armToken = & az @armTokenArgs
if ($LASTEXITCODE -eq 0 -and $armToken) {
    $headers['X-Databricks-Azure-SP-Management-Token'] = $armToken
}

function Invoke-DatabricksApi {
    param(
        [Parameter(Mandatory)][ValidateSet('GET', 'POST', 'PUT', 'PATCH', 'DELETE')][string]$Method,
        [Parameter(Mandatory)][string]$Path,
        [object]$Body = $null,
        [hashtable]$CustomHeaders = $headers,
        [switch]$AllowNotFound
    )

    $uri = "$baseUri$Path"
    $params = @{
        Method  = $Method
        Uri     = $uri
        Headers = $CustomHeaders
    }
    if ($null -ne $Body) {
        $params.Body = if ($Body -is [string]) { $Body } else { $Body | ConvertTo-Json -Depth 30 -Compress }
    }

    try {
        return Invoke-RestMethod @params
    } catch {
        $statusCode = $null
        if ($_.Exception.Response) {
            $statusCode = [int]$_.Exception.Response.StatusCode
        }
        if ($AllowNotFound -and $statusCode -eq 404) {
            return $null
        }
        $errDetail = $_.ErrorDetails.Message
        throw "Databricks API $Method $Path failed (HTTP $statusCode): $errDetail $($_.Exception.Message)"
    }
}

function Wait-WorkspaceControlPlaneReady {
    Write-Host 'Verifying Databricks workspace control-plane readiness...'
    for ($attempt = 1; $attempt -le 36; $attempt++) {
        try {
            $me = Invoke-DatabricksApi -Method GET -Path '/api/2.0/preview/scim/v2/Me'
            Write-Host "Connected to workspace as '$($me.userName)'."
            return
        } catch {
            if ($_.Exception.Message -match 'Did not find workspace with specified org ID|Unable to determine workspace context') {
                Write-Host "  [$(Get-Date -Format 'HH:mm:ss')] Waiting for initial Azure Databricks account/workspace activation in portal (attempt $attempt/36)..."
                Start-Sleep -Seconds 10
                continue
            }
            throw
        }
    }
    throw "Workspace '$baseUri' is not yet activated in the Databricks control plane. Launch the workspace once in the Azure Portal to complete first-time tenant/account setup, then re-run Initialize-DatabricksAnalytics.ps1."
}

Wait-WorkspaceControlPlaneReady

# 1. Inspect Unity Catalog Metastore Assignment & Resolve Default Catalog
Write-Host 'Checking Unity Catalog metastore assignment...'
$metastoreAssignment = $null
for ($ucAttempt = 1; $ucAttempt -le 12; $ucAttempt++) {
    $metastoreAssignment = Invoke-DatabricksApi -Method GET -Path '/api/2.1/unity-catalog/current-metastore-assignment' -AllowNotFound
    if ($metastoreAssignment) { break }
    Write-Host "  Waiting for automatic Unity Catalog metastore assignment (attempt $ucAttempt/12)..."
    Start-Sleep -Seconds 10
}
if (-not $metastoreAssignment) {
    throw 'Workspace does not have a Unity Catalog metastore assigned yet. Ensure Unity Catalog is enabled for this workspace.'
}

$resolvedCatalog = if ($CatalogName -and $CatalogName -ne 'auto') {
    $CatalogName
} elseif ($metastoreAssignment.default_catalog_name -and $metastoreAssignment.default_catalog_name -ne 'hive_metastore') {
    $metastoreAssignment.default_catalog_name
} else {
    $catList = Invoke-DatabricksApi -Method GET -Path '/api/2.1/unity-catalog/catalogs'
    $candidate = $catList.catalogs | Where-Object { $_.name -notin @('system', 'samples', 'hive_metastore', '__databricks_internal') } | Select-Object -First 1
    if ($candidate) { $candidate.name } else { throw 'No writable Unity Catalog found in workspace.' }
}
Write-Host "Using Unity Catalog: $resolvedCatalog.$SchemaName"

# 2. Configure Unity Catalog Storage Credential backed by Access Connector
$credentialName = 'finops_hub_adls_credential'
$existingCred = Invoke-DatabricksApi -Method GET -Path "/api/2.1/unity-catalog/storage-credentials/$credentialName" -AllowNotFound
if (-not $existingCred) {
    Write-Host "Creating Unity Catalog storage credential '$credentialName'..."
    $credCreated = $false
    for ($credAttempt = 1; $credAttempt -le 12; $credAttempt++) {
        try {
            Invoke-DatabricksApi -Method POST -Path '/api/2.1/unity-catalog/storage-credentials' -Body @{
                name                   = $credentialName
                azure_managed_identity = @{
                    access_connector_id = $AccessConnectorResourceId
                }
                read_only              = $true
                comment                = 'Read-only Managed Identity credential for FinOps Hub ADLS Gen2 storage accounts'
            } | Out-Null
            $credCreated = $true
            break
        } catch {
            if ($_.Exception.Message -match 'UC_CREDENTIAL_MI_IS_MISSING_READER_ROLE' -and $credAttempt -lt 12) {
                Write-Host "  Waiting for Azure RBAC propagation of Access Connector self-Reader role (attempt $credAttempt/12)..."
                Start-Sleep -Seconds 10
                continue
            }
            throw
        }
    }
    if (-not $credCreated) {
        throw "Timed out waiting for Access Connector self-Reader RBAC propagation on '$AccessConnectorResourceId'."
    }
} elseif ($existingCred.azure_managed_identity.access_connector_id -ne $AccessConnectorResourceId) {
    Write-Host "Updating Unity Catalog storage credential '$credentialName'..."
    Invoke-DatabricksApi -Method PATCH -Path "/api/2.1/unity-catalog/storage-credentials/$credentialName" -Body @{
        azure_managed_identity = @{
            access_connector_id = $AccessConnectorResourceId
        }
        read_only              = $true
        force                  = $true
        comment                = 'Read-only Managed Identity credential for FinOps Hub ADLS Gen2 storage accounts'
    } | Out-Null
} else {
    Write-Host "Unity Catalog storage credential '$credentialName' already up to date."
}

# 3. Register Read-Only External Locations for Attached FinOps Hub Containers
$storageAccountNames = @()
foreach ($saId in $FinopsHubStorageAccountIds) {
    $parts = $saId.Trim('/').Split('/')
    $saSub = $parts[1]
    $saAccount = $parts[-1]
    $storageAccountNames += $saAccount

    $containersJson = & az storage container-rm list --subscription $saSub --storage-account $saAccount --query '[].name' --output json
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to list ARM containers on storage account '$saAccount'."
    }
    $existingContainers = @($containersJson | ConvertFrom-Json)

    foreach ($container in ($existingContainers | Where-Object { $_ -in @('config', 'ingestion', 'msexports', 'exports') })) {
        $extLocName = "finops_hub_${saAccount}_${container}"
        $extUrl = "abfss://${container}@${saAccount}.dfs.core.windows.net/"
        $existingLoc = Invoke-DatabricksApi -Method GET -Path "/api/2.1/unity-catalog/external-locations/$extLocName" -AllowNotFound
        if (-not $existingLoc) {
            Write-Host "Creating external location '$extLocName' -> $extUrl"
            Invoke-DatabricksApi -Method POST -Path '/api/2.1/unity-catalog/external-locations' -Body @{
                name            = $extLocName
                url             = $extUrl
                credential_name = $credentialName
                read_only       = $true
                skip_validation = $true
                comment         = "FinOps Hub '$saAccount' container '$container' (read-only)"
            } | Out-Null
        } else {
            Write-Host "External location '$extLocName' already registered."
        }
    }
}

# 4. Upload Ingestion/Reconciliation Notebook & SQL Queries
$workspaceDir = '/Shared/FinOpsHub'
Invoke-DatabricksApi -Method POST -Path '/api/2.0/workspace/mkdirs' -Body @{ path = $workspaceDir } | Out-Null

$notebookLocalPath = Join-Path $PSScriptRoot 'notebooks/finops_hub_ingest_and_reconcile.py'
$notebookRemotePath = "$workspaceDir/finops_hub_ingest_and_reconcile"
$notebookB64 = [Convert]::ToBase64String([IO.File]::ReadAllBytes($notebookLocalPath))
Write-Host "Uploading notebook to '$notebookRemotePath'..."
Invoke-DatabricksApi -Method POST -Path '/api/2.0/workspace/import' -Body @{
    path      = $notebookRemotePath
    format    = 'SOURCE'
    language  = 'PYTHON'
    overwrite = $true
    content   = $notebookB64
} | Out-Null

$sqlLocalPath = Join-Path $PSScriptRoot 'sql/finops_analytics_queries.sql'
$sqlRemotePath = "$workspaceDir/finops_analytics_queries"
$sqlB64 = [Convert]::ToBase64String([IO.File]::ReadAllBytes($sqlLocalPath))
Write-Host "Uploading SQL query pack to '$sqlRemotePath'..."
Invoke-DatabricksApi -Method POST -Path '/api/2.0/workspace/import' -Body @{
    path      = $sqlRemotePath
    format    = 'SOURCE'
    language  = 'SQL'
    overwrite = $true
    content   = $sqlB64
} | Out-Null

# 5. Select Latest LTS Spark Runtime & Create/Update Databricks Job
$versionsResp = Invoke-DatabricksApi -Method GET -Path '/api/2.0/clusters/spark-versions'
$ltsCandidates = $versionsResp.versions | Where-Object {
    $_.key -match '^\d+\.\d+\.x-scala2\.12$' -and $_.name -match 'LTS' -and $_.key -notmatch 'gpu|ml|photon|aarch64'
} | Sort-Object { [version](($_.key -split '\.x-')[0] + '.0') }
$sparkVersion = if ($ltsCandidates) { ($ltsCandidates | Select-Object -Last 1).key } else { '15.4.x-scala2.12' }
Write-Host "Selected Databricks LTS runtime: $sparkVersion"

$currentUser = Invoke-DatabricksApi -Method GET -Path '/api/2.0/preview/scim/v2/Me'
$singleUserName = $currentUser.userName

$jobName = 'FinOps Hub - Delta Ingestion & Reconciliation'
$jobSettings = @{
    name                = $jobName
    max_concurrent_runs = 1
    schedule            = @{
        quartz_cron_expression = '0 15 3 * * ?'
        timezone_id            = 'UTC'
        pause_status           = if ($EnableDailySchedule) { 'UNPAUSED' } else { 'PAUSED' }
    }
    job_clusters        = @(
        @{
            job_cluster_key = 'finops_ingest_cluster'
            new_cluster     = @{
                spark_version      = $sparkVersion
                node_type_id       = 'Standard_D4ads_v5'
                num_workers        = 0
                data_security_mode = 'SINGLE_USER'
                single_user_name   = $singleUserName
                spark_conf         = @{
                    'spark.databricks.cluster.profile' = 'singleNode'
                    'spark.master'                     = 'local[*, 4]'
                }
                custom_tags        = @{
                    ResourceClass = 'SingleNode'
                    workload      = 'finops-hub-databricks'
                }
            }
        }
    )
    tasks               = @(
        @{
            task_key        = 'ingest_and_reconcile'
            job_cluster_key = 'finops_ingest_cluster'
            notebook_task   = @{
                notebook_path   = $notebookRemotePath
                base_parameters = @{
                    catalog_name            = $resolvedCatalog
                    schema_name             = $SchemaName
                    finops_storage_accounts = ($storageAccountNames -join ',')
                    primary_storage_account = $PrimaryStorageAccountName
                }
            }
            timeout_seconds = 3600
        }
    )
}

$jobsList = Invoke-DatabricksApi -Method GET -Path '/api/2.1/jobs/list'
$existingJob = $jobsList.jobs | Where-Object { $_.settings.name -eq $jobName } | Select-Object -First 1
if ($existingJob) {
    $jobId = $existingJob.job_id
    Write-Host "Updating existing Databricks job '$jobName' (ID: $jobId)..."
    Invoke-DatabricksApi -Method POST -Path '/api/2.1/jobs/reset' -Body @{
        job_id       = $jobId
        new_settings = $jobSettings
    } | Out-Null
} else {
    Write-Host "Creating Databricks job '$jobName'..."
    $createdJob = Invoke-DatabricksApi -Method POST -Path '/api/2.1/jobs/create' -Body $jobSettings
    $jobId = $createdJob.job_id
}

# 6. Provision Classic/Pro SQL Warehouse (VNet-injected, 10-min auto-stop) in Parallel with Job Run
$warehouseName = 'FinOps Hub Analytics Warehouse'
$whList = Invoke-DatabricksApi -Method GET -Path '/api/2.0/sql/warehouses'
$existingWh = $whList.warehouses | Where-Object { $_.name -eq $warehouseName } | Select-Object -First 1
$whPayload = @{
    name                      = $warehouseName
    cluster_size              = '2X-Small'
    min_num_clusters          = 1
    max_num_clusters          = 1
    auto_stop_mins            = 10
    enable_photon             = $true
    enable_serverless_compute = $false
    warehouse_type            = 'PRO'
    tags                      = @{
        custom_tags = @(
            @{ key = 'workload'; value = 'finops-hub-databricks' }
        )
    }
}

if ($existingWh) {
    $warehouseId = $existingWh.id
    Write-Host "Using existing SQL Warehouse '$warehouseName' (ID: $warehouseId)..."
    Invoke-DatabricksApi -Method POST -Path "/api/2.0/sql/warehouses/$warehouseId/edit" -Body $whPayload | Out-Null
} else {
    Write-Host "Creating VNet-injected Pro SQL Warehouse '$warehouseName' (2X-Small, 10-min auto-stop)..."
    $createdWh = Invoke-DatabricksApi -Method POST -Path '/api/2.0/sql/warehouses' -Body $whPayload
    $warehouseId = $createdWh.id
}

# 7. Trigger Immediate Ingestion & Reconciliation Run and Wait for Completion
Write-Host "Triggering immediate run of job '$jobName' (ID: $jobId)..."
$runTrigger = Invoke-DatabricksApi -Method POST -Path '/api/2.1/jobs/run-now' -Body @{ job_id = $jobId }
$runId = $runTrigger.run_id
Write-Host "Waiting for job run $runId to complete..."

$deadline = (Get-Date).AddMinutes(25)
do {
    Start-Sleep -Seconds 15
    $runState = Invoke-DatabricksApi -Method GET -Path "/api/2.1/jobs/runs/get?run_id=$runId"
    $lifeCycle = $runState.state.life_cycle_state
    $resultState = $runState.state.result_state
    Write-Host "  [$(Get-Date -Format 'HH:mm:ss')] Run $runId state: $lifeCycle $(if ($resultState) { "($resultState)" })"
    if ($lifeCycle -in @('TERMINATED', 'SKIPPED', 'INTERNAL_ERROR')) {
        break
    }
} while ((Get-Date) -lt $deadline)

if ($runState.state.life_cycle_state -ne 'TERMINATED' -or $runState.state.result_state -ne 'SUCCESS') {
    $taskRunId = $runState.tasks[0].run_id
    $taskOut = if ($taskRunId) { Invoke-DatabricksApi -Method GET -Path "/api/2.1/jobs/runs/get-output?run_id=$taskRunId" -AllowNotFound } else { $null }
    throw "Databricks ingestion job run $runId did not succeed: state=$($runState.state | ConvertTo-Json -Compress) error=$($taskOut.error) trace=$($taskOut.error_trace)"
}

$taskRunId = $runState.tasks[0].run_id
$runOutput = Invoke-DatabricksApi -Method GET -Path "/api/2.1/jobs/runs/get-output?run_id=$taskRunId"
$reconciliationResult = $runOutput.notebook_output.result | ConvertFrom-Json -Depth 20

# 8. Create / Update & Publish 8-Page Lakeview AI/BI Dashboard
$dashboardDisplayName = 'FinOps Hub Cost & Reconciliation Overview'
$dashboardTemplatePath = Join-Path $PSScriptRoot 'dashboard/finops_cost_overview.lvdash.json'
$serializedDashboard = (Get-Content -Raw -LiteralPath $dashboardTemplatePath).Replace('__CATALOG__', $resolvedCatalog).Replace('__SCHEMA__', $SchemaName)

$dashList = Invoke-DatabricksApi -Method GET -Path '/api/2.0/lakeview/dashboards'
$existingDash = $dashList.dashboards | Where-Object { $_.display_name -eq $dashboardDisplayName -and $_.lifecycle_state -eq 'ACTIVE' } | Select-Object -First 1
if ($existingDash) {
    $dashboardId = $existingDash.dashboard_id
    $dashDetail = Invoke-DatabricksApi -Method GET -Path "/api/2.0/lakeview/dashboards/$dashboardId"
    Write-Host "Updating Lakeview dashboard '$dashboardDisplayName' (ID: $dashboardId)..."
    Invoke-DatabricksApi -Method PATCH -Path "/api/2.0/lakeview/dashboards/$dashboardId" -Body @{
        display_name         = $dashboardDisplayName
        warehouse_id         = $warehouseId
        serialized_dashboard = $serializedDashboard
        etag                 = $dashDetail.etag
    } | Out-Null
} else {
    Write-Host "Creating Lakeview dashboard '$dashboardDisplayName'..."
    $createdDash = Invoke-DatabricksApi -Method POST -Path '/api/2.0/lakeview/dashboards' -Body @{
        display_name         = $dashboardDisplayName
        parent_path          = $workspaceDir
        warehouse_id         = $warehouseId
        serialized_dashboard = $serializedDashboard
    }
    $dashboardId = $createdDash.dashboard_id
}

Write-Host "Publishing Lakeview dashboard '$dashboardDisplayName'..."
Invoke-DatabricksApi -Method POST -Path "/api/2.0/lakeview/dashboards/$dashboardId/published" -Body @{
    warehouse_id      = $warehouseId
    embed_credentials = $true
} | Out-Null

if ($StopWarehouseAfterVerify) {
    Write-Host "Stopping SQL Warehouse '$warehouseName' to prevent idle compute charges..."
    Invoke-DatabricksApi -Method POST -Path "/api/2.0/sql/warehouses/$warehouseId/stop" | Out-Null
}

[pscustomobject]@{
    WorkspaceUrl           = $baseUri
    Catalog                = $resolvedCatalog
    Schema                 = $SchemaName
    PrimaryFinOpsHub       = $reconciliationResult.primary_storage_account
    JobId                  = $jobId
    LastRunId              = $runId
    SqlWarehouseId         = $warehouseId
    DashboardId            = $dashboardId
    PublishedDashboardUrl  = "$baseUri/dashboardsv3/$dashboardId/published"
    HubMetadata            = $reconciliationResult.hub_metadata
    ReconciliationSummary  = $reconciliationResult.reconciliation
}
