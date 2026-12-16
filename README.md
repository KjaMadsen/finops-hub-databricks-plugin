# FinOps Hub — Azure Databricks Analytics Plugin

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)

A modular **Azure Verified Modules (AVM)** Bicep plugin and **Unity Catalog / AI/BI** analytics suite that adds **Azure Databricks** alongside any [Microsoft FinOps Toolkit](https://github.com/microsoft/finops-toolkit) **FinOps Hub** deployment—either **after** an existing FinOps Hub is running or **co-deployed** in a single Bicep template.

![FinOps Hub Cost & Reconciliation Overview — Azure Databricks AI/BI Dashboard](./docs/media/finops-hub-databricks-dashboard.png)

---

## Highlights

- **Non-invasive plugin design:** Attaches to one or more existing or newly deployed FinOps Hub ADLS Gen2 storage accounts using read-only `Storage Blob Data Reader` RBAC (`avm/ptn/authorization/resource-role-assignment:0.1.2`) and Private Endpoints (`avm/res/network/private-endpoint:0.12.2`). Existing FinOps Hub Data Factory pipelines, Key Vaults, storage accounts, and Azure Data Explorer / Fabric backends remain completely untouched.
- **100% pinned Azure Verified Modules (AVM) & zero-trust networking:**
  - VNet-injected Azure Databricks Premium workspace (`avm/res/databricks/workspace:0.12.1`) with **Secure Cluster Connectivity** (`disablePublicIp: true`), private managed storage (`privateStorageAccount: 'Enabled'`), and Unity Catalog enabled by default.
  - Works out of the box when enterprise Azure Policy enforces `publicNetworkAccess: Disabled` and `allowSharedKeyAccess: false` on storage accounts.
  - Optional bidirectional **ALZ Hub VNet peering** (`hubVirtualNetworkResourceId`), centralized **Private DNS Zone** integration (`privatelink.azuredatabricks.net`, `privatelink.blob.core.windows.net`, `privatelink.dfs.core.windows.net`), and workspace `databricks_ui_api` + `browser_authentication` Private Link endpoints for private jump-server access.
- **Passwordless Unity Catalog governance:**
  - Uses an Azure Databricks Access Connector (`avm/res/databricks/access-connector:0.4.3`) with system-assigned managed identity to register a read-only Unity Catalog Storage Credential and read-only External Locations across `config`, `ingestion`, and `msexports`/`exports`.
- **FOCUS 1.2 + FinOps Toolkit v15 Delta Lake & Reconciliation Engine:**
  - Normalizes FOCUS `1.0-preview`, `1.0`, and `1.2` schemas into Bronze, Silver (`focus_costs_silver`), and Gold Delta tables, deduplicating historical `CreateNewReport` Cost Management export snapshots automatically.
  - Extracts FinOps Toolkit v15 SKU, vCPU core-hour (`ConsumedCoreHours`), Windows/SQL Server **Azure Hybrid Benefit (AHB)** eligibility (`SkuLicenseType`, `SkuLicenseStatus`, `SkuLicenseQuantity`, `SkuLicenseUnusedQuantity`), discount categories, and governance tags (`environment`, `workload`).
  - Produces a `reconciliation_audit` Delta table verifying exact row-count and sub-cent financial parity between FinOps Hub ADLS files and Databricks Delta tables.
- **Full 8-Page FinOps Toolkit AI/BI Dashboard Suite:**
  - Automatically publishes an 81-widget, 9-page (Global Filter Bar + 8 canvas pages) Databricks AI/BI (Lakeview) dashboard replicating the FinOps Toolkit hub dashboard capabilities—including native **`AI_FORECAST`** 14-day spend forecasting with confidence bands.

---

## Architecture

```text
┌────────────────────────────────────┐        Read-Only Private Link (dfs/blob)        ┌──────────────────────────────────────────────────────────┐
│ Existing / New FinOps Hub(s)       │ ◄────────────────────────────────────────────── │ FinOps Hub Databricks Analytics Plugin                   │
│  • ADLS Gen2 (config, ingestion,   │        + Storage Blob Data Reader (MI)          │  • VNet (snet-databricks-public/private, snet-pe)        │
│    msexports / exports)            │                                                 │  • Access Connector (System-Assigned Managed Identity)   │
│  • Data Factory & Optional ADX     │                                                 │  • Databricks Premium Workspace (Unity Catalog)          │
└────────────────────────────────────┘                                                 │    ├─ Bronze / Silver (FOCUS 1.2 + AHB) / Gold Delta     │
                                                                                       │    ├─ Hub-to-Delta Reconciliation Audit                  │
┌────────────────────────────────────┐        Optional Hub VNet Peering + Private Link │    ├─ Auto-Stopping VNet Pro SQL Warehouse (2X-Small)    │
│ ALZ Hub VNet / Jump Server         │ ──────────────────────────────────────────────► │    └─ 8-Page FinOps Toolkit AI/BI Dashboard + Filters    │
│  • privatelink.azuredatabricks.net │        (databricks_ui_api + browser_auth)       └──────────────────────────────────────────────────────────┘
└────────────────────────────────────┘
```

---

## Dashboard Pages Included

The published AI/BI dashboard ([`dashboard/finops_cost_overview.lvdash.json`](./dashboard/finops_cost_overview.lvdash.json)) includes a **Global Filter Bar** (*Charge Date Range*, *Subscription*, *Service Category*, *Resource Group*, *Discount Category*, *Environment Tag*) and **8 FinOps Framework pages**:

| Page | FinOps Domain | Key Capabilities |
| --- | --- | --- |
| **1. About** | Overview | FinOps Framework capability map, monitored spend/subscription/row KPIs, Hub-to-Delta variance (`$0.00`), and attached FinOps Hub `settings.json` inventory |
| **2. Summary** | Understand | Daily sparkline KPIs (Effective, Billed, Savings), cumulative running total area chart, and spend breakdowns by service category, subscription, region, service, resource type, and resource group |
| **3. Anomaly management** | Understand | Peak/average/spike KPIs, **14-day `AI_FORECAST` spend projection with confidence bands**, daily spend vs. DoD % combo chart, and rolling 14-day Z-score spike log |
| **4. Data ingestion** | Understand | Ingested row volumes by hub & layer, List-vs-Contracted-vs-Effective alignment chart, hub configuration metadata, and row/cent-exact `reconciliation_audit` table |
| **5. Rate optimization** | Optimize | Effective Savings Rate (`ESR %`), negotiated vs. commitment savings KPIs, spend share by discount category, monthly ESR combo trend, and discounted vs. undiscounted SKU candidates |
| **6. Licensing + SaaS** | Optimize | Total consumed vCore-hours, Windows Server & SQL Server **Azure Hybrid Benefit (AHB)** eligibility, unclaimed AHB candidate spend, and per-resource vCPU license capacity inventory |
| **7. Budgeting** | Quantify | Latest-month vs. prior-month cumulative burn-up, daily burn rate, subscription MoM variance, and full-month run-rate projections |
| **8. Invoicing + chargeback** | Manage | Billed vs. effective spend over time, subscription MoM deltas, `environment` & `workload` tag allocation charts, and full publisher/subscription/tag chargeback statement |

---

## Prerequisites

- **PowerShell 7+** (`pwsh`)
- **Azure CLI** (`az`) with Bicep (`az bicep install`)
- Permissions:
  - `Contributor` (or equivalent) on the target subscription / resource group for the Databricks plugin
  - `Role Based Access Control Administrator` or `Owner` on the target FinOps Hub storage account(s) to grant read-only `Storage Blob Data Reader` to the Databricks Access Connector
  - `Network Contributor` on the hub VNet and Private DNS zones *(only when enabling optional ALZ hub peering and centralized Private DNS)*

---

## Quickstart

### Option A: Deploy Standalone (After an Existing FinOps Hub)

1. Update `finopsHubStorageAccountResourceIds` in [`main.bicepparam`](./main.bicepparam) (or start from [`examples/standalone/main.bicepparam`](./examples/standalone/main.bicepparam) or [`examples/hub-peered-private-link/main.bicepparam`](./examples/hub-peered-private-link/main.bicepparam)).
2. Preview with Azure `what-if`, then deploy infrastructure and initialize Unity Catalog, Delta tables, and the 8-page dashboard:

```powershell
# 1. Preview infrastructure changes (runs az deployment sub what-if)
./Deploy.ps1 -SubscriptionId '<target-subscription-id>'

# 2. Deploy Azure infrastructure + initialize Unity Catalog, Delta tables & 8-page AI/BI Dashboard
./Deploy.ps1 -SubscriptionId '<target-subscription-id>' -Apply -InitializeAnalytics -StopWarehouseAfterVerify
```

> **First-time Azure Databricks tenant note:** If this is the very first Azure Databricks workspace ever created in your Entra tenant, open the workspace URL once in the Azure Portal (`Launch Workspace`) to activate your tenant's Databricks account, then run `./Initialize-DatabricksAnalytics.ps1 -StopWarehouseAfterVerify`.

### Option B: Co-Deploy Alongside a FinOps Hub in One Bicep Template

Reference [`modules/plugin.bicep`](./modules/plugin.bicep) directly from your FinOps Hub deployment template and pass `[finopsHub.outputs.storageAccountId]` (see [`examples/co-deployed-with-finops-hub/main.bicep`](./examples/co-deployed-with-finops-hub/main.bicep)):

```bicep
module databricksAnalytics 'modules/plugin.bicep' = {
  params: {
    workspaceName: 'dbw-${hubName}-${location}'
    location: location
    finopsHubStorageAccountResourceIds: [
      finopsHub.outputs.storageAccountId
    ]
    logAnalyticsWorkspaceResourceId: logAnalyticsWorkspaceResourceId
  }
}
```

---

## Repository Structure

| Path | Description |
| --- | --- |
| [`main.bicep`](./main.bicep) | Subscription-scoped standalone entrypoint creating the plugin resource group and invoking `modules/plugin.bicep` |
| [`main.bicepparam`](./main.bicepparam) | Default standalone parameter template |
| [`modules/plugin.bicep`](./modules/plugin.bicep) | Composable resource-group-scoped plugin module (100% pinned AVM) |
| [`Deploy.ps1`](./Deploy.ps1) | Idempotent PowerShell 7 deployment runner (`what-if` preview by default, `-Apply`, `-InitializeAnalytics`, NSG rule preservation) |
| [`Initialize-DatabricksAnalytics.ps1`](./Initialize-DatabricksAnalytics.ps1) | Entra-authenticated bootstrapper for Unity Catalog credentials/external locations, ingestion job, auto-stopping Pro SQL Warehouse, and Lakeview dashboard |
| [`notebooks/finops_hub_ingest_and_reconcile.py`](./notebooks/finops_hub_ingest_and_reconcile.py) | PySpark FOCUS 1.0/1.2 + FinOps Toolkit v15 enrichment pipeline and Hub-to-Delta reconciliation audit |
| [`sql/finops_analytics_queries.sql`](./sql/finops_analytics_queries.sql) | 11 standalone Databricks SQL queries covering all FinOps Framework domains and `AI_FORECAST` |
| [`dashboard/finops_cost_overview.lvdash.json`](./dashboard/finops_cost_overview.lvdash.json) | 8-page + Global Filter Bar Databricks AI/BI Dashboard template (11 datasets, 81 widgets) |
| [`examples/`](./examples) | Ready-to-adapt configurations for standalone, ALZ hub-peered Private Link, and co-deployed scenarios |

---

## Key Bicep Parameters (`modules/plugin.bicep`)

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `finopsHubStorageAccountResourceIds` | `string[]` | *(Required)* | One or more FinOps Hub ADLS Gen2 storage account resource IDs to attach |
| `workspaceName` | `string` | `'dbw-finops-hub-${location}'` | Azure Databricks workspace name |
| `vnetAddressPrefix` | `string` | `'10.20.32.0/23'` | VNet CIDR block (`/25` public, `/25` private, `/26` private endpoints) |
| `enableFinopsStoragePrivateEndpoints` | `bool` | `true` | Deploy `dfs` and `blob` Private Endpoints for every attached FinOps Hub storage account |
| `enableWorkspacePrivateEndpoints` | `bool` | `false` | Deploy `databricks_ui_api` (and optional `browser_authentication`) Private Endpoints |
| `hubVirtualNetworkResourceId` | `string` | `''` | Optional ALZ hub VNet resource ID for bidirectional VNet peering |
| `existingDatabricksPrivateDnsZoneResourceId` | `string` | `''` | Optional centralized `privatelink.azuredatabricks.net` zone ID (creates local zone if empty) |
| `existingBlobPrivateDnsZoneResourceId` | `string` | `''` | Optional centralized `privatelink.blob.core.windows.net` zone ID (creates local zone if empty) |
| `existingDfsPrivateDnsZoneResourceId` | `string` | `''` | Optional centralized `privatelink.dfs.core.windows.net` zone ID (creates local zone if empty) |
| `enableNatGateway` | `bool` | `false` | Optional dedicated NAT Gateway + zone-redundant Standard Public IP for cluster subnets |
| `logAnalyticsWorkspaceResourceId` | `string` | `''` | Optional Log Analytics workspace ID for Databricks diagnostic logs |

---

## Cost Controls

- **Zero idle compute by default:** The ingestion pipeline runs on an ephemeral single-node job cluster (`Standard_D4ads_v5`) with its schedule `PAUSED` unless `-EnableDailySchedule` is passed.
- **Auto-stopping SQL Warehouse:** `FinOps Hub Analytics Warehouse` is provisioned as a `2X-Small` VNet Pro warehouse with a 10-minute auto-stop timer (and can be stopped immediately after verification via `-StopWarehouseAfterVerify`).

---

## License

Released under the [MIT License](./LICENSE).
