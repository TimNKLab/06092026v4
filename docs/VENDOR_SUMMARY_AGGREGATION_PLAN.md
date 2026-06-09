# Vendor Summary Aggregation Plan

**Status:** Implemented in code. Use `scripts/build_vendor_company_aggregates.py` to materialize `agg_vendor_company_daily`.

## Goal
Speed up Vendor Performance by avoiding repeated joins across:

- `fact_purchase_orders`
- `fact_purchase_order_lines`
- `fact_purchases`
- `dim_partners`

Current dashboard query is acceptable for February-scale data, but it will become more expensive as PO/bill history grows.

## Business Grain
Use company-level vendor, not individual contact.

Example:

- Lovani Beauty Indonesia PT (`res.partner.id = 1171`)
  - Ryan
  - Feby
  - Aziz

All PO, product, quantity, value, bill, and lead-time metrics assigned to Ryan/Feby/Aziz should roll up to `1171 / Lovani Beauty Indonesia PT`.

## Recommended Aggregate Table

`agg_vendor_company_daily`

### Grain

One row per:

```text
date + vendor_company_id
```

### Columns

| Column | Type | Notes |
|---|---|---|
| `date` | Date | PO date / confirmation date bucket |
| `vendor_company_id` | Int64 | Canonical company-level partner ID |
| `vendor_company_name` | String | Canonical company-level partner name |
| `po_count` | Int64 | Distinct POs |
| `po_line_count` | Int64 | PO lines |
| `total_po_value` | Float64 | Sum PO line subtotal |
| `total_ordered_qty` | Float64 | Sum ordered qty |
| `total_received_qty` | Float64 | Sum received qty |
| `bill_count` | Int64 | Distinct vendor bills linked to POs |
| `total_bill_value` | Float64 | Sum bill line actual price × qty |
| `lead_time_days_sum` | Float64 | Sum PO → vendor bill days, for weighted average |
| `lead_time_po_count` | Int64 | Count of POs with bill date |

### Period Query Formula

For arbitrary dashboard date range:

```sql
SELECT
  vendor_company_name AS vendor_name,
  SUM(po_count) AS total_orders,
  SUM(total_po_value) AS total_po_value,
  SUM(total_ordered_qty) AS total_ordered_qty,
  SUM(total_received_qty) AS total_received_qty,
  CASE WHEN SUM(total_ordered_qty) > 0
       THEN SUM(total_received_qty) / SUM(total_ordered_qty)
       ELSE 0 END AS service_level,
  CASE WHEN SUM(lead_time_po_count) > 0
       THEN SUM(lead_time_days_sum) / SUM(lead_time_po_count)
       ELSE 0 END AS avg_lead_time_days,
  SUM(lead_time_po_count) AS lead_time_po_count,
  SUM(total_bill_value) AS total_bill_value,
  SUM(bill_count) AS total_bills
FROM agg_vendor_company_daily
WHERE date BETWEEN ? AND ?
GROUP BY vendor_company_id, vendor_company_name
```

Then calculate concentration using grand total in outer query:

```text
concentration_pct = vendor total_po_value / all vendors total_po_value × 100
```

## Why Daily Aggregate, Not Monthly Only?

Daily grain allows flexible ranges:

- MTD
- last month
- custom 7 days
- arbitrary date picker
- future YoY/MoM comparisons

Monthly aggregate can be added later if history becomes very large, but daily is the right first aggregate.

## ETL Integration Recommendation

1. Build `etl/core/vendor_aggregator.py`.
2. Add a task `update_vendor_company_aggregates(target_date)`.
3. Chain it after:
   - `update_purchase_orders_star_schema`
   - `update_purchase_order_lines_star_schema`
   - purchase/vendor bill fact update
4. Register DuckDB view `agg_vendor_company_daily`.
5. Update `query_vendor_performance_summary()` to prefer aggregate fast-path and fallback to raw fact joins if aggregate is missing.

## Dependency

`dim_partners.parquet` must include:

- `parent_partner_id`
- `parent_partner_name`
- `commercial_partner_id`
- `commercial_partner_name`

Use:

```bash
python scripts/refresh_dim_partners.py
```

or in Docker:

```bash
docker-compose exec nkdash python3 scripts/refresh_dim_partners.py
```
