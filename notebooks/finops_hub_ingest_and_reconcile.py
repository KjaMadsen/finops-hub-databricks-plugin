# Databricks notebook source
# MAGIC %md
# MAGIC # FinOps Hub — Databricks Delta Ingestion & Reconciliation Plugin
# MAGIC
# MAGIC Reads FOCUS cost data from one or more FinOps Hub ADLS Gen2 storage accounts via Unity Catalog External Locations (backed by an Azure Databricks Access Connector with read-only `Storage Blob Data Reader`), normalizes schemas to FOCUS 1.2 in Delta Lake, builds Gold analytical tables/views, and reconciles totals against the source FinOps Hub files.

# COMMAND ----------

import json
import re
from datetime import datetime, timezone
from decimal import Decimal
from pyspark.sql import DataFrame, functions as F, types as T

dbutils.widgets.text("catalog_name", "auto", "Unity Catalog Name (or 'auto')")
dbutils.widgets.text("schema_name", "finops_hub", "Target Schema Name")
dbutils.widgets.text("finops_storage_accounts", "", "Comma-separated FinOps Hub storage account names")
dbutils.widgets.text("primary_storage_account", "", "Optional primary FinOps Hub storage account name")

raw_catalog = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip() or "finops_hub"
storage_accounts = [
    s.strip()
    for s in dbutils.widgets.get("finops_storage_accounts").split(",")
    if s.strip()
]
configured_primary_account = dbutils.widgets.get("primary_storage_account").strip()

if not storage_accounts:
    raise ValueError("Parameter 'finops_storage_accounts' must specify at least one FinOps Hub storage account name.")

if raw_catalog.lower() in ("", "auto"):
    current_cat = spark.sql("SELECT current_catalog() AS cat").collect()[0]["cat"]
    if not current_cat or current_cat == "hive_metastore":
        cats = [
            r["catalog"]
            for r in spark.sql("SHOW CATALOGS").collect()
            if r["catalog"] not in ("system", "samples", "hive_metastore", "__databricks_internal")
        ]
        catalog_name = cats[0] if cats else "hive_metastore"
    else:
        catalog_name = current_cat
else:
    catalog_name = raw_catalog

target_ns = f"`{catalog_name}`.`{schema_name}`"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_ns}")
print(f"Using target namespace: {target_ns}")
print(f"Attached FinOps Hub storage accounts: {storage_accounts}")

# COMMAND ----------

def list_files_recursive(root_uri: str):
    """Recursively list non-empty data files under an ABFSS URI."""
    results = []
    stack = [root_uri]
    while stack:
        current = stack.pop()
        try:
            entries = dbutils.fs.ls(current)
        except Exception as exc:
            msg = str(exc)
            if "PathNotFound" in msg or "FileNotFoundException" in msg or "404" in msg:
                continue
            raise
        for entry in entries:
            if entry.isDir() or entry.path.endswith("/"):
                if entry.path != current:
                    stack.append(entry.path)
            else:
                results.append((entry.path, int(entry.size), int(getattr(entry, "modificationTime", 0))))
    return results


def read_hub_settings(account: str) -> dict:
    """Read FinOps Hub config/settings.json if available."""
    settings_uri = f"abfss://config@{account}.dfs.core.windows.net/settings.json"
    try:
        raw = dbutils.fs.head(settings_uri, 65536)
        parsed = json.loads(raw)
        return {
            "storage_account": account,
            "ftk_version": str(parsed.get("version", "unknown")),
            "scopes": json.dumps(parsed.get("scopes", [])),
            "retention": json.dumps(parsed.get("retention", {})),
            "settings_found": True,
        }
    except Exception:
        return {
            "storage_account": account,
            "ftk_version": "unknown",
            "scopes": "[]",
            "retention": "{}",
            "settings_found": False,
        }


def select_latest_export_files(file_tuples):
    """
    Cost Management exports with CreateNewReport write each run into
    .../<exportName>/<YYYYMMDD-YYYYMMDD>/<runTimestampOrGuid>/<file>.
    Group by export period directory and keep only the latest run directory
    so historical re-exports within the same period are never double-counted.
    """
    data_files = [
        (path, size, mtime)
        for (path, size, mtime) in file_tuples
        if size > 0
        and not path.lower().endswith("manifest.json")
        and (
            path.lower().endswith(".parquet")
            or path.lower().endswith(".csv")
            or path.lower().endswith(".csv.gz")
            or path.lower().endswith(".gz")
        )
    ]
    if not data_files:
        return []

    run_dir_pattern = re.compile(r"^(.*?/\d{8}-\d{8})/([^/]+)/[^/]+$")
    grouped = {}
    passthrough = []

    for path, size, mtime in data_files:
        match = run_dir_pattern.match(path)
        if match:
            period_key, run_folder = match.group(1), match.group(2)
            grouped.setdefault(period_key, {}).setdefault(run_folder, []).append((path, size, mtime))
        else:
            passthrough.append((path, size, mtime))

    selected = list(passthrough)
    for period_key, runs in grouped.items():
        latest_run_folder = max(
            runs.keys(),
            key=lambda rf: (max(x[2] for x in runs[rf]), rf),
        )
        selected.extend(runs[latest_run_folder])
    return selected

# COMMAND ----------

hub_meta_rows = []
discovered_sources = []

for account in storage_accounts:
    meta = read_hub_settings(account)
    ingestion_uri = f"abfss://ingestion@{account}.dfs.core.windows.net/"
    ingestion_all = list_files_recursive(ingestion_uri)
    ingestion_cost_files = [
        (p, sz, mt)
        for (p, sz, mt) in ingestion_all
        if sz > 0
        and p.lower().endswith(".parquet")
        and "/recommendations/" not in p.lower()
        and "/prices/" not in p.lower()
        and "/reservation" not in p.lower()
    ]

    raw_export_files = []
    raw_container_used = ""
    for raw_container in ("msexports", "exports"):
        candidate_uri = f"abfss://{raw_container}@{account}.dfs.core.windows.net/"
        try:
            candidate_all = list_files_recursive(candidate_uri)
        except Exception:
            candidate_all = []
        latest_exports = select_latest_export_files(candidate_all)
        if latest_exports:
            raw_export_files = latest_exports
            raw_container_used = raw_container
            break

    meta["ingestion_parquet_files"] = len(ingestion_cost_files)
    meta["raw_export_latest_files"] = len(raw_export_files)
    meta["raw_export_container"] = raw_container_used
    meta["discovered_at"] = datetime.now(timezone.utc).isoformat()
    hub_meta_rows.append(meta)

    if ingestion_cost_files:
        discovered_sources.append((account, "ingestion", "ingestion", [x[0] for x in ingestion_cost_files]))
    if raw_export_files:
        discovered_sources.append((account, "raw_export", raw_container_used, [x[0] for x in raw_export_files]))

print("Hub discovery summary:")
for row in hub_meta_rows:
    print(json.dumps(row, indent=2))

meta_df = spark.createDataFrame(hub_meta_rows)
meta_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{target_ns}.hub_metadata")

# COMMAND ----------

def load_files_as_strings(paths, storage_account: str, source_layer: str, container_name: str) -> DataFrame:
    """Read Parquet or CSV files with schema evolution and preserve all columns cleanly."""
    parquet_paths = [p for p in paths if p.lower().endswith(".parquet")]
    csv_paths = [p for p in paths if not p.lower().endswith(".parquet")]
    dfs = []

    if parquet_paths:
        pdf = spark.read.option("mergeSchema", "true").parquet(*parquet_paths)
        dfs.append(pdf)

    if csv_paths:
        cdf = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("escape", '"')
            .option("quote", '"')
            .csv(csv_paths)
        )
        dfs.append(cdf)

    if not dfs:
        return None

    combined = dfs[0]
    for extra in dfs[1:]:
        combined = combined.unionByName(extra, allowMissingColumns=True)

    return (
        combined.withColumn("_hub_storage_account", F.lit(storage_account))
        .withColumn("_source_layer", F.lit(source_layer))
        .withColumn("_source_container", F.lit(container_name))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def resolve_col_expr(df: DataFrame, candidates, target_type: str = "string"):
    """Case-insensitive column resolver supporting FOCUS 1.0-preview, 1.0, and 1.2 column variants."""
    lower_map = {c.lower(): c for c in df.columns}
    matched_cols = []
    for cand in candidates:
        actual = lower_map.get(cand.lower())
        if actual:
            col_ref = F.col(f"`{actual}`")
            if target_type == "decimal":
                matched_cols.append(
                    F.when(F.trim(col_ref.cast("string")) == "", F.lit(None).cast("decimal(38,12)"))
                    .otherwise(col_ref.cast("decimal(38,12)"))
                )
            elif target_type == "timestamp":
                str_col = F.trim(col_ref.cast("string"))
                matched_cols.append(
                    F.when(
                        col_ref.isNull() | (str_col == ""),
                        F.lit(None).cast("timestamp"),
                    ).otherwise(
                        F.coalesce(
                            F.expr(f"try_to_timestamp(`{actual}`)"),
                            F.expr(f"try_to_timestamp(CAST(`{actual}` AS STRING), \"yyyy-MM-dd'T'HH:mmX\")"),
                            F.expr(f"try_to_timestamp(SUBSTRING(CAST(`{actual}` AS STRING), 1, 10), 'yyyy-MM-dd')"),
                        )
                    )
                )
            else:
                matched_cols.append(
                    F.when(F.trim(col_ref.cast("string")) == "", F.lit(None).cast("string"))
                    .otherwise(col_ref.cast("string"))
                )
    if not matched_cols:
        if target_type == "decimal":
            return F.lit(None).cast("decimal(38,12)")
        if target_type == "timestamp":
            return F.lit(None).cast("timestamp")
        return F.lit(None).cast("string")
    return matched_cols[0] if len(matched_cols) == 1 else F.coalesce(*matched_cols)


def normalize_to_focus_1_2(df: DataFrame) -> DataFrame:
    """Normalize FOCUS 1.0-preview / 1.0 / 1.2 cost rows into a canonical FOCUS 1.2 schema."""
    billed_cost = F.coalesce(resolve_col_expr(df, ["BilledCost", "CostInBillingCurrency"], "decimal"), F.lit(Decimal("0")))
    effective_cost = F.coalesce(resolve_col_expr(df, ["EffectiveCost", "BilledCost", "CostInBillingCurrency"], "decimal"), billed_cost)
    contracted_raw = resolve_col_expr(df, ["ContractedCost"], "decimal")
    contracted_cost = F.coalesce(contracted_raw, effective_cost)
    list_raw = resolve_col_expr(df, ["ListCost"], "decimal")
    list_cost = F.coalesce(list_raw, contracted_cost)

    charge_period_start = resolve_col_expr(df, ["ChargePeriodStart", "Date"], "timestamp")
    charge_period_end = resolve_col_expr(df, ["ChargePeriodEnd"], "timestamp")
    billing_period_start = resolve_col_expr(df, ["BillingPeriodStart"], "timestamp")
    billing_period_end = resolve_col_expr(df, ["BillingPeriodEnd"], "timestamp")
    charge_date = F.to_date(F.coalesce(charge_period_start, billing_period_start))
    billing_month = F.to_date(F.date_trunc("MONTH", F.coalesce(charge_period_start, billing_period_start)))

    charge_category = F.coalesce(resolve_col_expr(df, ["ChargeCategory"]), F.lit("Usage"))
    charge_class = resolve_col_expr(df, ["ChargeClass"])
    commitment_id = F.lower(resolve_col_expr(df, ["CommitmentDiscountId"]))
    is_amortized_purchase = (charge_category == F.lit("Purchase")) & F.coalesce(
        commitment_id.isNotNull(), F.lit(False)
    )

    negotiated_savings = F.when(is_amortized_purchase, F.lit(Decimal("0"))).otherwise(list_cost - contracted_cost)
    commitment_savings = F.when(is_amortized_purchase, F.lit(Decimal("0"))).otherwise(contracted_cost - effective_cost)
    total_savings = F.when(is_amortized_purchase, F.lit(Decimal("0"))).otherwise(list_cost - effective_cost)

    sku_details_json = resolve_col_expr(df, ["x_SkuDetails"])
    sku_price_details_json = resolve_col_expr(df, ["SkuPriceDetails"])
    tags_json = resolve_col_expr(df, ["Tags"])
    sku_meter_cat = resolve_col_expr(df, ["x_SkuMeterCategory", "ServiceName", "MeterCategory"])
    sku_meter_subcat = resolve_col_expr(df, ["x_SkuMeterSubcategory", "MeterSubCategory"])
    sku_desc = resolve_col_expr(df, ["x_SkuDescription", "ChargeDescription"])
    consumed_qty = resolve_col_expr(df, ["ConsumedQuantity", "Quantity"], "decimal")

    sku_core_count = F.coalesce(
        F.get_json_object(sku_details_json, "$.VCPUs").cast("int"),
        F.get_json_object(sku_details_json, "$.VCores").cast("int"),
        F.get_json_object(sku_details_json, "$.vCores").cast("int"),
        F.get_json_object(sku_price_details_json, "$.CoreCount").cast("int"),
    )
    sku_instance_type = F.coalesce(
        F.get_json_object(sku_details_json, "$.ServiceType"),
        F.get_json_object(sku_details_json, "$.ServerSku"),
        F.get_json_object(sku_price_details_json, "$.InstanceType"),
    )
    sku_image_type = F.coalesce(
        F.get_json_object(sku_details_json, "$.ImageType"),
        F.get_json_object(sku_price_details_json, "$.OperatingSystem"),
    )
    sql_ahb_flag = F.lower(F.get_json_object(sku_details_json, "$.AHB"))
    consumed_core_hours = F.when(
        sku_core_count.isNotNull() & consumed_qty.isNotNull(),
        (sku_core_count.cast("decimal(38,6)") * consumed_qty).cast("decimal(38,6)"),
    ).otherwise(F.lit(None).cast("decimal(38,6)"))

    is_windows = (
        F.coalesce(sku_image_type, F.lit("")).ilike("%windows%")
        | F.coalesce(sku_meter_subcat, F.lit("")).ilike("%windows%")
        | F.coalesce(sku_desc, F.lit("")).ilike("%windows%")
    )
    is_sql = (
        F.coalesce(sku_meter_subcat, F.lit("")).ilike("%sql%")
        | F.coalesce(sku_meter_cat, F.lit("")).ilike("%sql%")
        | sql_ahb_flag.isNotNull()
    )
    sku_license_type = (
        F.when(is_windows, F.lit("Windows Server"))
        .when(is_sql, F.lit("SQL Server"))
        .when(sku_core_count.isNotNull(), F.lit("Linux / Cloud-Native"))
        .otherwise(F.lit(None).cast("string"))
    )
    sku_license_status = (
        F.when(
            F.coalesce(sku_image_type, F.lit("")).ilike("%byol%")
            | (sql_ahb_flag == F.lit("true"))
            | F.coalesce(sku_meter_subcat, F.lit("")).ilike("%hybrid benefit%"),
            F.lit("Enabled"),
        )
        .when(is_windows | is_sql, F.lit("Not Enabled"))
        .when(sku_core_count.isNotNull(), F.lit("Not Applicable (Linux)"))
        .otherwise(F.lit(None).cast("string"))
    )
    sku_license_qty = (
        F.when(
            (is_windows | is_sql) & sku_core_count.isNotNull(),
            F.greatest(sku_core_count, F.lit(8)),
        )
        .when(sku_core_count.isNotNull(), sku_core_count)
        .otherwise(F.lit(None).cast("int"))
    )
    sku_license_unused_qty = F.when(
        (sku_license_status == F.lit("Enabled")) & sku_license_qty.isNotNull() & sku_core_count.isNotNull(),
        F.greatest(sku_license_qty - sku_core_count, F.lit(0)),
    ).otherwise(F.lit(0))

    discount_category = (
        F.when(commitment_id.isNotNull() | (commitment_savings > F.lit(Decimal("0.0001"))), F.lit("Commitment Discount"))
        .when(negotiated_savings > F.lit(Decimal("0.0001")), F.lit("Negotiated Discount"))
        .otherwise(F.lit("No Discount (List Rate)"))
    )

    tag_environment = F.coalesce(
        F.nullif(F.trim(F.get_json_object(tags_json, "$.environment")), F.lit("")),
        F.nullif(F.trim(F.get_json_object(tags_json, "$.Environment")), F.lit("")),
        F.lit("(untagged)"),
    )
    tag_workload = F.coalesce(
        F.nullif(F.trim(F.get_json_object(tags_json, "$.workload")), F.lit("")),
        F.nullif(F.trim(F.get_json_object(tags_json, "$.Workload")), F.lit("")),
        F.nullif(F.trim(F.get_json_object(tags_json, "$.application")), F.lit("")),
        F.nullif(F.trim(F.get_json_object(tags_json, "$.aks-managed-poolName")), F.lit("")),
        F.lit("(untagged)"),
    )
    toolkit_tool = F.nullif(F.trim(F.get_json_object(tags_json, "$.ftk-tool")), F.lit(""))

    return df.select(
        F.col("_hub_storage_account").alias("hub_storage_account"),
        F.col("_source_layer").alias("source_layer"),
        F.col("_source_container").alias("source_container"),
        F.col("_source_file").alias("source_file"),
        F.col("_ingested_at").alias("ingested_at"),
        charge_date.alias("ChargeDate"),
        billing_month.alias("BillingMonth"),
        charge_period_start.alias("ChargePeriodStart"),
        charge_period_end.alias("ChargePeriodEnd"),
        billing_period_start.alias("BillingPeriodStart"),
        billing_period_end.alias("BillingPeriodEnd"),
        F.coalesce(resolve_col_expr(df, ["BillingCurrency"]), F.lit("USD")).alias("BillingCurrency"),
        resolve_col_expr(df, ["PricingCurrency", "x_PricingCurrency"]).alias("PricingCurrency"),
        F.coalesce(resolve_col_expr(df, ["PricingCategory"]), F.lit("Standard")).alias("PricingCategory"),
        discount_category.alias("DiscountCategory"),
        billed_cost.alias("BilledCost"),
        effective_cost.alias("EffectiveCost"),
        contracted_cost.alias("ContractedCost"),
        list_cost.alias("ListCost"),
        negotiated_savings.alias("NegotiatedDiscountSavings"),
        commitment_savings.alias("CommitmentDiscountSavings"),
        total_savings.alias("TotalSavings"),
        F.lower(resolve_col_expr(df, ["BillingAccountId"])).alias("BillingAccountId"),
        resolve_col_expr(df, ["BillingAccountName"]).alias("BillingAccountName"),
        resolve_col_expr(df, ["x_BillingProfileName"]).alias("BillingProfileName"),
        resolve_col_expr(df, ["x_InvoiceSectionName"]).alias("InvoiceSectionName"),
        F.lower(resolve_col_expr(df, ["SubAccountId", "SubscriptionId"])).alias("SubAccountId"),
        F.coalesce(resolve_col_expr(df, ["SubAccountName", "SubscriptionName"]), F.lower(resolve_col_expr(df, ["SubAccountId", "SubscriptionId"]))).alias("SubAccountName"),
        F.coalesce(resolve_col_expr(df, ["ProviderName"]), F.lit("Microsoft")).alias("ProviderName"),
        F.coalesce(resolve_col_expr(df, ["PublisherName"]), F.lit("Microsoft")).alias("PublisherName"),
        resolve_col_expr(df, ["InvoiceIssuerName"]).alias("InvoiceIssuerName"),
        F.coalesce(resolve_col_expr(df, ["ServiceCategory"]), F.lit("Other")).alias("ServiceCategory"),
        resolve_col_expr(df, ["ServiceSubcategory"]).alias("ServiceSubcategory"),
        F.coalesce(resolve_col_expr(df, ["ServiceName", "MeterCategory"]), F.lit("Unspecified")).alias("ServiceName"),
        F.lower(resolve_col_expr(df, ["ResourceId"])).alias("ResourceId"),
        F.coalesce(F.lower(resolve_col_expr(df, ["ResourceName"])), F.lit("(unallocated)")).alias("ResourceName"),
        F.coalesce(F.lower(resolve_col_expr(df, ["ResourceType"])), F.lit("(subscription-level)")).alias("ResourceType"),
        F.coalesce(F.lower(resolve_col_expr(df, ["x_ResourceGroupName", "ResourceGroup"])), F.lit("(subscription-level)")).alias("ResourceGroupName"),
        resolve_col_expr(df, ["RegionId", "ResourceLocation"]).alias("RegionId"),
        F.coalesce(resolve_col_expr(df, ["RegionName", "RegionId", "ResourceLocation"]), F.lit("Global")).alias("RegionName"),
        charge_category.alias("ChargeCategory"),
        charge_class.alias("ChargeClass"),
        resolve_col_expr(df, ["ChargeDescription"]).alias("ChargeDescription"),
        resolve_col_expr(df, ["ChargeFrequency"]).alias("ChargeFrequency"),
        resolve_col_expr(df, ["SkuId"]).alias("SkuId"),
        resolve_col_expr(df, ["SkuPriceId"]).alias("SkuPriceId"),
        F.coalesce(resolve_col_expr(df, ["SkuMeter", "x_SkuMeterName", "MeterName"]), F.lit("Unspecified")).alias("SkuMeter"),
        sku_meter_cat.alias("SkuMeterCategory"),
        sku_meter_subcat.alias("SkuMeterSubcategory"),
        sku_desc.alias("SkuDescription"),
        resolve_col_expr(df, ["x_SkuServiceFamily"]).alias("SkuServiceFamily"),
        resolve_col_expr(df, ["x_SkuTerm"]).alias("SkuTerm"),
        resolve_col_expr(df, ["x_SkuTier"]).alias("SkuTier"),
        sku_instance_type.alias("SkuInstanceType"),
        sku_image_type.alias("SkuImageType"),
        sku_core_count.alias("SkuCoreCount"),
        consumed_core_hours.alias("ConsumedCoreHours"),
        sku_license_type.alias("SkuLicenseType"),
        sku_license_status.alias("SkuLicenseStatus"),
        sku_license_qty.alias("SkuLicenseQuantity"),
        sku_license_unused_qty.alias("SkuLicenseUnusedQuantity"),
        consumed_qty.alias("ConsumedQuantity"),
        resolve_col_expr(df, ["ConsumedUnit", "UnitOfMeasure"]).alias("ConsumedUnit"),
        resolve_col_expr(df, ["PricingQuantity"], "decimal").alias("PricingQuantity"),
        resolve_col_expr(df, ["PricingUnit"]).alias("PricingUnit"),
        commitment_id.alias("CommitmentDiscountId"),
        resolve_col_expr(df, ["CommitmentDiscountName"]).alias("CommitmentDiscountName"),
        resolve_col_expr(df, ["CommitmentDiscountType"]).alias("CommitmentDiscountType"),
        resolve_col_expr(df, ["CommitmentDiscountCategory"]).alias("CommitmentDiscountCategory"),
        resolve_col_expr(df, ["CommitmentDiscountStatus"]).alias("CommitmentDiscountStatus"),
        resolve_col_expr(df, ["InvoiceId", "x_InvoiceId"]).alias("InvoiceId"),
        resolve_col_expr(df, ["x_CostCenter"]).alias("CostCenter"),
        tag_environment.alias("TagEnvironment"),
        tag_workload.alias("TagWorkload"),
        toolkit_tool.alias("ToolkitTool"),
        sku_details_json.alias("SkuDetailsJson"),
        sku_price_details_json.alias("SkuPriceDetailsJson"),
        tags_json.alias("TagsJson"),
    )

# COMMAND ----------

normalized_layers = []
for account, layer, container, paths in discovered_sources:
    print(f"Loading {len(paths)} file(s) from {account}/{container} ({layer})...")
    raw_df = load_files_as_strings(paths, account, layer, container)
    if raw_df is not None:
        normalized_layers.append(normalize_to_focus_1_2(raw_df))

if not normalized_layers:
    raise RuntimeError("No cost files were found in ingestion/ or msexports/exports/ on any attached FinOps Hub storage account.")

all_layers_df = normalized_layers[0]
for extra_df in normalized_layers[1:]:
    all_layers_df = all_layers_df.unionByName(extra_df)

all_layers_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{target_ns}.bronze_finops_costs_all_layers")

# Determine preferred layer per (hub_storage_account, BillingMonth, SubAccountId):
# Prefer FinOps Hub's normalized 'ingestion' Parquet layer whenever present; fall back to 'raw_export'.
preferred_layer_keys = (
    spark.table(f"{target_ns}.bronze_finops_costs_all_layers")
    .groupBy("hub_storage_account", "BillingMonth", "SubAccountId")
    .agg(
        F.min(
            F.when(F.col("source_layer") == "ingestion", F.lit(1)).otherwise(F.lit(2))
        ).alias("preferred_rank")
    )
    .withColumn(
        "preferred_layer",
        F.when(F.col("preferred_rank") == 1, F.lit("ingestion")).otherwise(F.lit("raw_export")),
    )
    .drop("preferred_rank")
)

# Determine primary storage account if not explicitly configured:
# Pick the hub with 'ingestion' data and highest ftk_version (or first configured hub with data).
available_hubs = [
    r["hub_storage_account"]
    for r in spark.table(f"{target_ns}.bronze_finops_costs_all_layers")
    .select("hub_storage_account")
    .distinct()
    .collect()
]

if configured_primary_account and configured_primary_account in available_hubs:
    effective_primary_account = configured_primary_account
else:
    ranked_hubs = sorted(
        hub_meta_rows,
        key=lambda m: (
            m["storage_account"] in available_hubs,
            m["ingestion_parquet_files"] > 0,
            m["ftk_version"] not in ("unknown", "0.3"),
            m["ftk_version"],
        ),
        reverse=True,
    )
    effective_primary_account = ranked_hubs[0]["storage_account"]

print(f"Effective primary FinOps Hub storage account: {effective_primary_account}")

silver_df = (
    spark.table(f"{target_ns}.bronze_finops_costs_all_layers")
    .alias("b")
    .join(
        preferred_layer_keys.alias("p"),
        on=[
            F.col("b.hub_storage_account") == F.col("p.hub_storage_account"),
            F.col("b.BillingMonth").eqNullSafe(F.col("p.BillingMonth")),
            F.col("b.SubAccountId").eqNullSafe(F.col("p.SubAccountId")),
            F.col("b.source_layer") == F.col("p.preferred_layer"),
        ],
        how="inner",
    )
    .select("b.*")
    .withColumn("IsPrimaryHub", F.col("hub_storage_account") == F.lit(effective_primary_account))
)

silver_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{target_ns}.focus_costs_silver")

spark.sql(f"""
CREATE OR REPLACE VIEW {target_ns}.v_primary_focus_costs AS
SELECT *
FROM {target_ns}.focus_costs_silver
WHERE IsPrimaryHub = true
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {target_ns}.gold_monthly_cost_summary AS
SELECT
  hub_storage_account,
  IsPrimaryHub,
  BillingMonth,
  SubAccountId,
  COALESCE(SubAccountName, SubAccountId) AS SubAccountName,
  BillingCurrency,
  COUNT(*) AS RowCount,
  CAST(SUM(BilledCost) AS DECIMAL(38, 6)) AS TotalBilledCost,
  CAST(SUM(EffectiveCost) AS DECIMAL(38, 6)) AS TotalEffectiveCost,
  CAST(SUM(ContractedCost) AS DECIMAL(38, 6)) AS TotalContractedCost,
  CAST(SUM(ListCost) AS DECIMAL(38, 6)) AS TotalListCost,
  CAST(SUM(NegotiatedDiscountSavings) AS DECIMAL(38, 6)) AS TotalNegotiatedSavings,
  CAST(SUM(CommitmentDiscountSavings) AS DECIMAL(38, 6)) AS TotalCommitmentSavings,
  CAST(SUM(TotalSavings) AS DECIMAL(38, 6)) AS TotalSavings
FROM {target_ns}.focus_costs_silver
GROUP BY
  hub_storage_account,
  IsPrimaryHub,
  BillingMonth,
  SubAccountId,
  COALESCE(SubAccountName, SubAccountId),
  BillingCurrency
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {target_ns}.gold_service_cost_summary AS
SELECT
  hub_storage_account,
  IsPrimaryHub,
  BillingMonth,
  ServiceCategory,
  ServiceName,
  COALESCE(SubAccountName, SubAccountId) AS SubAccountName,
  COALESCE(RegionName, RegionId, 'Global') AS RegionName,
  BillingCurrency,
  COUNT(*) AS RowCount,
  CAST(SUM(BilledCost) AS DECIMAL(38, 6)) AS TotalBilledCost,
  CAST(SUM(EffectiveCost) AS DECIMAL(38, 6)) AS TotalEffectiveCost,
  CAST(SUM(TotalSavings) AS DECIMAL(38, 6)) AS TotalSavings
FROM {target_ns}.focus_costs_silver
GROUP BY
  hub_storage_account,
  IsPrimaryHub,
  BillingMonth,
  ServiceCategory,
  ServiceName,
  COALESCE(SubAccountName, SubAccountId),
  COALESCE(RegionName, RegionId, 'Global'),
  BillingCurrency
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {target_ns}.gold_resource_group_cost_summary AS
SELECT
  hub_storage_account,
  IsPrimaryHub,
  BillingMonth,
  COALESCE(SubAccountName, SubAccountId) AS SubAccountName,
  COALESCE(ResourceGroupName, '(subscription-level)') AS ResourceGroupName,
  ServiceName,
  ChargeCategory,
  BillingCurrency,
  COUNT(*) AS RowCount,
  CAST(SUM(BilledCost) AS DECIMAL(38, 6)) AS TotalBilledCost,
  CAST(SUM(EffectiveCost) AS DECIMAL(38, 6)) AS TotalEffectiveCost
FROM {target_ns}.focus_costs_silver
GROUP BY
  hub_storage_account,
  IsPrimaryHub,
  BillingMonth,
  COALESCE(SubAccountName, SubAccountId),
  COALESCE(ResourceGroupName, '(subscription-level)'),
  ServiceName,
  ChargeCategory,
  BillingCurrency
""")

# COMMAND ----------

# Reconcile source layers (FinOps Hub ADLS ingestion Parquet & latest raw exports) against Silver/Gold Delta
spark.sql(f"""
CREATE OR REPLACE TABLE {target_ns}.reconciliation_audit AS
WITH source_totals AS (
  SELECT
    hub_storage_account,
    source_layer,
    BillingMonth,
    SubAccountId,
    COALESCE(SubAccountName, SubAccountId) AS SubAccountName,
    BillingCurrency,
    COUNT(*) AS source_row_count,
    CAST(SUM(BilledCost) AS DECIMAL(38, 6)) AS source_billed_cost,
    CAST(SUM(EffectiveCost) AS DECIMAL(38, 6)) AS source_effective_cost
  FROM {target_ns}.bronze_finops_costs_all_layers
  GROUP BY
    hub_storage_account,
    source_layer,
    BillingMonth,
    SubAccountId,
    COALESCE(SubAccountName, SubAccountId),
    BillingCurrency
),
silver_totals AS (
  SELECT
    hub_storage_account,
    source_layer AS active_silver_layer,
    BillingMonth,
    SubAccountId,
    BillingCurrency,
    COUNT(*) AS delta_row_count,
    CAST(SUM(BilledCost) AS DECIMAL(38, 6)) AS delta_billed_cost,
    CAST(SUM(EffectiveCost) AS DECIMAL(38, 6)) AS delta_effective_cost
  FROM {target_ns}.focus_costs_silver
  GROUP BY
    hub_storage_account,
    source_layer,
    BillingMonth,
    SubAccountId,
    BillingCurrency
)
SELECT
  src.hub_storage_account,
  src.source_layer,
  slv.active_silver_layer,
  src.BillingMonth,
  src.SubAccountId,
  src.SubAccountName,
  src.BillingCurrency,
  src.source_row_count,
  slv.delta_row_count,
  src.source_billed_cost,
  slv.delta_billed_cost,
  CAST(COALESCE(slv.delta_billed_cost, 0) - src.source_billed_cost AS DECIMAL(38, 6)) AS billed_cost_variance,
  src.source_effective_cost,
  slv.delta_effective_cost,
  CAST(COALESCE(slv.delta_effective_cost, 0) - src.source_effective_cost AS DECIMAL(38, 6)) AS effective_cost_variance,
  CASE
    WHEN ABS(COALESCE(slv.delta_effective_cost, 0) - src.source_effective_cost) <= 0.01
     AND ABS(COALESCE(slv.delta_billed_cost, 0) - src.source_billed_cost) <= 0.01
    THEN 'PASS'
    ELSE 'CHECK_LAYER_DELTA'
  END AS reconciliation_status,
  CURRENT_TIMESTAMP() AS verified_at
FROM source_totals src
LEFT JOIN silver_totals slv
  ON src.hub_storage_account = slv.hub_storage_account
 AND src.BillingMonth <=> slv.BillingMonth
 AND src.SubAccountId <=> slv.SubAccountId
 AND src.BillingCurrency = slv.BillingCurrency
ORDER BY src.BillingMonth DESC, src.hub_storage_account, src.source_layer
""")

recon_rows = [r.asDict(recursive=True) for r in spark.table(f"{target_ns}.reconciliation_audit").collect()]
summary_payload = {
    "catalog": catalog_name,
    "schema": schema_name,
    "primary_storage_account": effective_primary_account,
    "hub_metadata": hub_meta_rows,
    "reconciliation_row_count": len(recon_rows),
    "reconciliation": [
        {
            k: (str(v) if isinstance(v, (Decimal, datetime)) or hasattr(v, "isoformat") else v)
            for k, v in row.items()
        }
        for row in recon_rows
    ],
}

print("Reconciliation summary:")
print(json.dumps(summary_payload, indent=2))
dbutils.notebook.exit(json.dumps(summary_payload))
