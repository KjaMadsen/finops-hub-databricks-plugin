-- ============================================================================
-- FinOps Hub — Azure Databricks SQL Analytics & Reconciliation Queries
-- Default schema: <catalog>.finops_hub
-- ============================================================================

-- 1. Executive KPI Summary (Primary FinOps Hub)
SELECT
  BillingCurrency,
  COUNT(DISTINCT BillingMonth) AS MonthsCovered,
  COUNT(DISTINCT SubAccountId) AS SubscriptionsCovered,
  SUM(RowCount) AS ChargeLineItems,
  ROUND(SUM(TotalListCost), 2) AS ListCost,
  ROUND(SUM(TotalContractedCost), 2) AS ContractedCost,
  ROUND(SUM(TotalEffectiveCost), 2) AS EffectiveCost,
  ROUND(SUM(TotalBilledCost), 2) AS BilledCost,
  ROUND(SUM(TotalSavings), 2) AS TotalSavings,
  ROUND(
    CASE WHEN SUM(TotalListCost) > 0 THEN (SUM(TotalSavings) / SUM(TotalListCost)) * 100 ELSE 0 END,
    2
  ) AS EffectiveSavingsRatePct
FROM gold_monthly_cost_summary
WHERE IsPrimaryHub = true
GROUP BY BillingCurrency;

-- 2. Monthly Spend & Savings Trend by Subscription
SELECT
  BillingMonth,
  SubAccountName,
  BillingCurrency,
  ROUND(TotalEffectiveCost, 2) AS EffectiveCost,
  ROUND(TotalBilledCost, 2) AS BilledCost,
  ROUND(TotalSavings, 2) AS TotalSavings,
  RowCount
FROM gold_monthly_cost_summary
WHERE IsPrimaryHub = true
ORDER BY BillingMonth DESC, EffectiveCost DESC;

-- 3. Spend Breakdown by Service Category & Azure Service
SELECT
  BillingMonth,
  ServiceCategory,
  ServiceName,
  RegionName,
  BillingCurrency,
  ROUND(SUM(TotalEffectiveCost), 2) AS EffectiveCost,
  ROUND(SUM(TotalBilledCost), 2) AS BilledCost,
  ROUND(SUM(TotalSavings), 2) AS TotalSavings
FROM gold_service_cost_summary
WHERE IsPrimaryHub = true
GROUP BY BillingMonth, ServiceCategory, ServiceName, RegionName, BillingCurrency
ORDER BY BillingMonth DESC, EffectiveCost DESC;

-- 4. Top 25 Resource Groups by Effective Cost
SELECT
  BillingMonth,
  SubAccountName,
  ResourceGroupName,
  BillingCurrency,
  ROUND(SUM(TotalEffectiveCost), 2) AS EffectiveCost,
  ROUND(SUM(TotalBilledCost), 2) AS BilledCost
FROM gold_resource_group_cost_summary
WHERE IsPrimaryHub = true
GROUP BY BillingMonth, SubAccountName, ResourceGroupName, BillingCurrency
ORDER BY EffectiveCost DESC
LIMIT 25;

-- 5. Rate Optimization — SKU Discount Breakdown & Undiscounted Candidates
SELECT
  SubAccountName,
  ServiceName,
  SkuMeter,
  DiscountCategory,
  ROUND(SUM(ConsumedQuantity), 2) AS ConsumedQuantity,
  MAX(COALESCE(ConsumedUnit, 'Units')) AS ConsumedUnit,
  ROUND(SUM(ListCost), 2) AS ListCost,
  ROUND(SUM(EffectiveCost), 2) AS EffectiveCost,
  ROUND(SUM(TotalSavings), 2) AS TotalSavings,
  ROUND(CASE WHEN SUM(ListCost) > 0 THEN (SUM(TotalSavings) / SUM(ListCost)) * 100 ELSE 0 END, 2) AS DiscountPct
FROM v_primary_focus_costs
GROUP BY SubAccountName, ServiceName, SkuMeter, DiscountCategory
ORDER BY EffectiveCost DESC;

-- 6. Anomaly Management — Daily Spend, DoD % Change & 14-Day Rolling Z-Score
WITH daily AS (
  SELECT ChargeDate, CAST(SUM(EffectiveCost) AS DOUBLE) AS EffectiveCost
  FROM v_primary_focus_costs
  WHERE ChargeDate IS NOT NULL
  GROUP BY ChargeDate
),
stats AS (
  SELECT
    ChargeDate,
    EffectiveCost,
    LAG(EffectiveCost) OVER (ORDER BY ChargeDate) AS PrevDayCost,
    AVG(EffectiveCost) OVER (ORDER BY ChargeDate ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS Rolling7dAvg,
    STDDEV_SAMP(EffectiveCost) OVER (ORDER BY ChargeDate ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) AS Rolling14dStd
  FROM daily
)
SELECT
  ChargeDate,
  ROUND(EffectiveCost, 2) AS EffectiveCost,
  ROUND(PrevDayCost, 2) AS PrevDayCost,
  ROUND(CASE WHEN PrevDayCost > 0 THEN ((EffectiveCost - PrevDayCost) / PrevDayCost) * 100 ELSE 0 END, 2) AS DoDChangePct,
  ROUND(Rolling7dAvg, 2) AS Rolling7dAvg,
  ROUND(CASE WHEN Rolling14dStd > 0 THEN (EffectiveCost - Rolling7dAvg) / Rolling14dStd ELSE 0 END, 2) AS ZScore
FROM stats
ORDER BY ChargeDate DESC;

-- 7. Anomaly Management — 14-Day AI Spend Forecast (Databricks AI_FORECAST)
WITH actuals AS (
  SELECT CAST(ChargeDate AS TIMESTAMP) AS ds, CAST(ROUND(SUM(EffectiveCost), 2) AS DOUBLE) AS cost
  FROM v_primary_focus_costs
  WHERE ChargeDate IS NOT NULL
  GROUP BY CAST(ChargeDate AS TIMESTAMP)
),
bounds AS (
  SELECT MAX(ds) AS max_ds FROM actuals
)
SELECT
  ds AS ForecastDate,
  ROUND(cost_forecast, 2) AS PredictedEffectiveCost,
  ROUND(cost_lower, 2) AS LowerBound,
  ROUND(cost_upper, 2) AS UpperBound
FROM AI_FORECAST(
  TABLE(actuals),
  horizon => (SELECT max_ds + INTERVAL 14 DAYS FROM bounds),
  time_col => 'ds',
  value_col => 'cost',
  parameters => '{"global_floor": 0}'
)
ORDER BY ForecastDate;

-- 8. Licensing + SaaS — Windows & SQL Server Azure Hybrid Benefit (AHB) & vCPU Inventory
SELECT
  SkuLicenseType,
  SkuLicenseStatus,
  SubAccountName,
  ResourceGroupName,
  ResourceName,
  ResourceType,
  COALESCE(SkuInstanceType, SkuMeter) AS Sku,
  MAX(SkuCoreCount) AS SkuCores,
  MAX(SkuLicenseQuantity) AS RequiredLicenseCores,
  MAX(SkuLicenseUnusedQuantity) AS UnusedAhbCores,
  ROUND(SUM(COALESCE(ConsumedCoreHours, 0)), 2) AS ConsumedCoreHours,
  ROUND(SUM(EffectiveCost), 2) AS EffectiveCost
FROM v_primary_focus_costs
WHERE SkuLicenseType IS NOT NULL
GROUP BY SkuLicenseType, SkuLicenseStatus, SubAccountName, ResourceGroupName, ResourceName, ResourceType, COALESCE(SkuInstanceType, SkuMeter)
ORDER BY EffectiveCost DESC;

-- 9. Budgeting — Monthly Subscription Spend, MoM Variance & Full-Month Run-Rate
WITH sub_month AS (
  SELECT
    BillingMonth,
    SubAccountName,
    COUNT(DISTINCT ChargeDate) AS ActiveDays,
    DAY(LAST_DAY(BillingMonth)) AS DaysInMonth,
    ROUND(SUM(EffectiveCost), 2) AS EffectiveCost
  FROM v_primary_focus_costs
  WHERE BillingMonth IS NOT NULL
  GROUP BY BillingMonth, SubAccountName
)
SELECT
  BillingMonth,
  SubAccountName,
  ActiveDays,
  EffectiveCost,
  LAG(EffectiveCost) OVER (PARTITION BY SubAccountName ORDER BY BillingMonth) AS PriorMonthCost,
  ROUND(EffectiveCost - COALESCE(LAG(EffectiveCost) OVER (PARTITION BY SubAccountName ORDER BY BillingMonth), EffectiveCost), 2) AS MoMDelta,
  ROUND((EffectiveCost / ActiveDays) * DaysInMonth, 2) AS ProjectedFullMonthCost
FROM sub_month
ORDER BY BillingMonth DESC, EffectiveCost DESC;

-- 10. Invoicing + Chargeback — Allocation by Environment & Workload Tags
SELECT
  BillingMonth,
  SubAccountName,
  TagEnvironment,
  TagWorkload,
  ChargeCategory,
  ROUND(SUM(BilledCost), 2) AS BilledCost,
  ROUND(SUM(EffectiveCost), 2) AS EffectiveCost,
  ROUND(SUM(TotalSavings), 2) AS TotalSavings
FROM v_primary_focus_costs
GROUP BY BillingMonth, SubAccountName, TagEnvironment, TagWorkload, ChargeCategory
ORDER BY BillingMonth DESC, BilledCost DESC;

-- 11. Data Ingestion — FinOps Hub-to-Databricks Reconciliation Audit
SELECT
  hub_storage_account,
  source_layer,
  active_silver_layer,
  BillingMonth,
  SubAccountName,
  BillingCurrency,
  source_row_count,
  delta_row_count,
  ROUND(source_billed_cost, 4) AS hub_billed_cost,
  ROUND(delta_billed_cost, 4) AS databricks_billed_cost,
  ROUND(billed_cost_variance, 6) AS billed_variance,
  ROUND(source_effective_cost, 4) AS hub_effective_cost,
  ROUND(delta_effective_cost, 4) AS databricks_effective_cost,
  ROUND(effective_cost_variance, 6) AS effective_variance,
  reconciliation_status,
  verified_at
FROM reconciliation_audit
ORDER BY BillingMonth DESC, hub_storage_account, source_layer;
