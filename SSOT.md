# NKDash — Single Source of Truth (SSOT)

> **This is the ONE canonical document for NKDash.** README, knowledge graph, architecture,
> ETL guide, and developer documentation all consolidate here. Other docs either point to this
> file or live under `docs/archive/` for history. If anything elsewhere conflicts with this
> document, **this document wins** — and should be corrected to match the codebase.

- **Version:** 5.3 (Reconciliation R3)
- **Last Validated:** 2026-06-09 — verified against cloned repo `main`
- **Supersedes / absorbs:** `README.md` (now a pointer), `DOCUMENTATION.md` (removed), `MIGRATION/knowledge_graph.md` (removed; content in §3)
- **Change Log:** see [§12 Changelog](#12-changelog)

---

## Table of Contents
1. [What is NKDash](#1-what-is-nkdash)
2. [Quick Start](#2-quick-start)
3. [Codebase Ground Truth (authoritative current state)](#3-codebase-ground-truth-authoritative-current-state)
4. [Architecture (Solo Mode)](#4-architecture-solo-mode)
5. [Data Contract & Data Lake Layout](#5-data-contract--data-lake-layout)
6. [ETL Reference (sources, tasks, business rules)](#6-etl-reference-sources-tasks-business-rules)
7. [DuckDB Views & Dashboard Queries](#7-duckdb-views--dashboard-queries)
8. [Knowledge Graph (entities, components, strategy)](#8-knowledge-graph-entities-components-strategy)
9. [Milestone History](#9-milestone-history)
10. [Operations Runbook](#10-operations-runbook)
11. [Open Items / Blockers](#11-open-items--blockers)
12. [Changelog](#12-changelog)

---

## 1. What is NKDash

NKDash is a **Business Intelligence + ETL platform** for **New Khatulistiwa (NK)** retail/FMCG
operations. It pulls data from **Odoo (ERP)** via RPC, lands it as **Parquet** in a local data lake,
and serves fast analytics through a **Dash** dashboard, queried with **DuckDB in-memory**.

It is built to support prescriptive decisions:
- **Smart Procurement** — data-driven purchasing.
- **Dynamic Pricing** — margin-aware pricing & promo strategy.
- **Inventory Balancing** — manage slow-moving stock via Super Inventory aggregation.
- **Vendor Insights** — performance / reliability auditing from purchase facts.

**Stack:** Plotly Dash + Dash Mantine Components (BI UI) · Streamlit (Admin UI) · Polars (ETL) ·
DuckDB in-memory (query) · Python `schedule` (orchestration) · SQLite (IPC queue) · supervisord
(process manager) · Docker (1 container). **No Celery, no Redis, no external database.**

---

## 2. Quick Start

```bash
# 1. Clone
git clone <repo-url>
cd nkdash

# 2. Configure environment (see variables below)
cp .env.example .env   # if present; otherwise create .env
nano .env

# 3. Ensure the data lake folder exists (Parquet storage)
mkdir -p data-lake

# 4. Build & run the whole stack (single container, 3 processes)
docker-compose up -d --build
```

| Service | URL | Audience |
|---|---|---|
| **Dashboard (Dash BI)** | `http://localhost:8050` | Public / C-level |
| **Admin UI (Streamlit)** | `http://localhost:8501` | Maintainer |
| **Scheduler** | (no port, daemon) | Automated ETL |

**Production validation after boot:**
```bash
docker-compose exec nkdash python3 tests/phase4_production_validator.py
```

### Environment variables (`.env`)
```ini
# Odoo connection (the ONLY component that hits Odoo is the scheduler/ETL)
ODOO_HOST=your-odoo-instance.odoo.com
ODOO_PORT=443
ODOO_PROTOCOL=jsonrpc+ssl
ODOO_DB=your_database
ODOO_USERNAME=your_email@example.com
ODOO_API_KEY=your_api_key      # NEVER commit this; use env or temporary shell override

# Data lake root — keep this identical across all processes
DATA_LAKE_ROOT=/data-lake
```
> Security: do not commit API keys to `.env`, docs, logs, or source. Use environment variables.

---

## 3. Codebase Ground Truth (authoritative current state)

> Verified by inspecting the cloned `main` on 2026-06-09. This section is the tie-breaker for any
> ambiguity in the narrative milestone history (§9).

### Dash pages (`pages/`, auto-discovered via `use_pages`)
`home.py` (registered `/`, title **"Executive Overview"** — this IS the executive/C-level page),
`sales.py`, `sales_drilldown.py`, `inventory.py`, `customer.py`, `vendor_performance.py`.
- ❌ **No `pages/executive.py`** — older plans called for one; it was folded into `home.py`.
- ❌ **No `pages/operational.py`** — correctly deleted; ETL ops live in the Streamlit Admin.

### Services (`services/`)
`duckdb_connector.py`, `sales_metrics.py`, `profit_metrics.py`, `inventory_metrics.py`,
`overview_metrics.py`, **`vendor_metrics.py`** (wraps vendor DuckDB queries with empty-DataFrame
fallbacks), `sales_charts.py`, `profit_charts.py`, `inventory_charts.py`, `cache.py`,
`versioned_cache.py`, `data_validator.py`, `performance_monitor.py`, `etl_ops.py`.
- Decoupling verified: **zero** `import celery` / `import redis` / `import odoorpc` in `pages/` or `services/`.

### ETL package (`etl/`)
- `etl/core/`: `schema.py`, `cost_engine.py`, `profit_calculator.py`, `inventory_aggregator.py`,
  `vendor_aggregator.py`, **`executive_aggregator.py`** (`build_executive_aggregates` →
  `update_agg_executive_revenue_daily`), **`full_sync.py`** (Celery-free range orchestrator,
  `sync_one_day`).
- `etl/extract/`: `dimensions`, `pos`, `pos_orders`, `sale_orders`, `invoices`, `purchase_orders`,
  `inventory_moves`, `stock_quants`.
- `etl/transform/`: `pos`, `pos_orders`, `sale_orders`, `invoices`, `purchase_orders`, `inventory`, `_utils`.
- `etl/load/`: `raw.py`, `star_schema.py`.
- `etl/tasks.py`: plain-function **`TASK_REGISTRY`** (no `@app.task`).
- ✅ **Celery fully removed (R3, 2026-06-09).** The legacy god-file `etl_tasks.py` and the
  `etl/pipelines/` package (which imported Celery `app`) have been **deleted**, along with the
  Celery/Docker GUI runners (`etl_runner.py`, `detl_runner.py`, `manage-etl.bat`) and the 21
  `scripts/*` that depended on `etl_tasks`. The live Solo-Mode path is the modular `etl/` package +
  `scheduler/main.py` + `etl/core/full_sync.py`. There is no Celery code left in the repo.

### Admin (`admin/`, Streamlit)
`app.py`, `core.py`, `theme.py`, and pages: `1_scanner.py`, `2_trigger.py`, `3_logs.py`,
`4_health.py` (incl. **Repair Queue Schema**), `5_vendor_aggregates.py`, `6_full_odoo_sync.py`,
`7_inventory_diagnostics.py`. One-off legacy scripts archived under `admin/legacy_ops/`.

### Scheduler (`scheduler/main.py`) queue task types
> As of 2026-06-09 (R2), `run_full_daily_pipeline` and `run_backfill_pipeline` **delegate to**
> `etl/core/full_sync.py` (`sync_one_day` / `run_full_range_sync`). The automated daily run therefore
> materializes the **same complete dataset+aggregate set** as the Streamlit "Full Odoo Range Sync" —
> including executive revenue (`fact_pos_orders`/`fact_sale_orders`/`agg_executive_revenue_daily`),
> vendor (PO facts + `agg_vendor_company_daily`), and inventory aggregates
> (`agg_inventory_daily`/`agg_inventory_snapshot_daily`). Previously the inline daily pipeline built
> only POS/invoices/inventory-moves/quants/profit/sales, leaving Executive Overview, Vendor
> Performance, and the Super-Inventory fast-path stale between manual syncs.

`daily_pipeline`, `refresh_dimensions`, `refresh_dim_partners`, `vendor_company_aggregate`,
`full_odoo_range_sync`, `backfill_history`. Queue table (`queue`) self-healed by
`ensure_queue_schema()` on startup and before every poll.

### Tests
**152 active test functions** across 14 files under `tests/` (excluding `tests/archive/`). Largest:
`test_chart_structures.py` (17), `test_inventory_page_thorough.py` (17),
`test_overview_page_thorough.py` (16), `dash_performance_audit.py` (14),
`test_callback_latency.py` (14), `test_inventory_parity.py` (7), `test_profit_etl.py` (7).
- 🔴 The "**52/52**" figure repeated in older milestone notes is **stale** (M12 snapshot). Use **152**.

### Terminology — "Days of Sales" (was "Days of Cover" / "DSI" / "Days Left")
The metric `on_hand_qty / avg_daily_units_sold` is now labelled **"Days of Sales"** everywhere in
the UI. Earlier the same metric appeared under inconsistent names — "DSI (Days)", "Days of Cover",
"Days Left", "Median DSI" — which caused confusion. As of 2026-06-09 all **user-facing labels**
(AgGrid headers, KPI card "Median Days of Sales", chart titles "Days of Sales Distribution" /
"Lowest Days of Sales", axis/hover text) read **"Days of Sales"**.
- ⚠️ **Name mismatch (intentional):** the **internal field / dict key / AgGrid `field` / component id**
  is still `days_of_cover` (and ids like `inventory-stock-kpi-dsi`, local vars `median_dsi`). Only the
  display strings were renamed to avoid breaking callbacks and CSV consumers. When reading code, map
  internal `days_of_cover` → UI "Days of Sales".

### Dependencies (`requirements.txt`)
Dash 2.18.2, dash-mantine-components 2.4.0, dash-ag-grid 31.2.0, gunicorn 23.0.0, plotly, pandas,
numpy, Flask-Caching, **streamlit**, **supervisor**, **polars**, **duckdb**, **pyarrow**,
**schedule**, odoorpc 0.10.1, pydantic, openpyxl, psutil.
**Removed (deprecated):** `celery`, `redis`, `dash-extensions`.

---

## 4. Architecture (Solo Mode)

```
┌─────────────────────────────────────────────────────────────┐
│                       NKDash Solo Mode                       │
│                    supervisord (PID 1)                       │
├──────────────────┬──────────────────┬───────────────────────┤
│  Dash BI (8050)  │  Admin UI (8501) │  Scheduler (daemon)   │
│  gunicorn        │  streamlit       │  python `schedule`    │
│  PUBLIC / C-Level│  Maintainer      │  ETL & Polars (Odoo)  │
└──────────────────┴──────────────────┴───────────────────────┘
│                  /data-lake (bind mount)                     │
│   raw/   clean/   star-schema/   admin/etl_queue.sqlite     │
└─────────────────────────────────────────────────────────────┘
```

- **Engine:** Polars (ETL transforms), DuckDB `:memory:` (dashboard query, no file lock).
- **Orchestrator:** Python `schedule` daemon (`scheduler/main.py`); daily run + queue polling.
- **IPC:** SQLite file `/data-lake/admin/etl_queue.sqlite`, table `queue`.
- **Range backfill:** Celery-free `etl/core/full_sync.py`, queued as `full_odoo_range_sync`.
- **Cost:** $0. Develop locally → deploy on **Oracle Cloud Free Tier** (Always Free ARM, never expires).
  See `docs/ORACLE_CLOUD_DEPLOY.md`.

### Decoupling boundary rules (hard contract)
- **Dash BI (public):** READ-ONLY from Parquet via DuckDB `:memory:`. Zero Odoo/ETL imports.
- **Admin UI (Streamlit):** READ/WRITE only to `etl_queue.sqlite` (IPC). READ-ONLY from Parquet.
- **ETL (Scheduler):** the only component hitting the Odoo API. Polars streaming writes to Parquet.
- No process imports code from another; they communicate only through files on `/data-lake`.

---

## 5. Data Contract & Data Lake Layout

All three processes agree on this directory tree (bind-mounted volume locally, Block Volume on Oracle).

```
/data-lake/
├── raw/                              # ETL writes; UI/Admin read-only
│   ├── pos_order_lines/year=YYYY/month=MM/day=DD/*.parquet
│   ├── account_move_out_invoice_lines/...
│   ├── account_move_in_invoice_lines/...
│   ├── inventory_moves/... · stock_quants/... · purchase_orders/... · pos_orders/... · sale_orders/...
├── clean/                            # ETL writes; UI/Admin read-only  (same hierarchy)
├── star-schema/                      # ETL writes; UI/Admin read-only
│   ├── fact_sales/ · fact_invoice_sales/ · fact_purchases/
│   ├── fact_pos_orders/ · fact_sale_orders/
│   ├── fact_purchase_orders/ · fact_purchase_order_lines/
│   ├── fact_inventory_moves/ · fact_stock_on_hand_snapshot/
│   ├── fact_product_cost_events/ · fact_product_cost_latest_daily/ · fact_sales_lines_profit/
│   ├── agg_sales_daily/ · agg_sales_daily_by_product/ · agg_sales_daily_by_principal/
│   ├── agg_profit_daily/ · agg_profit_daily_by_product/
│   ├── agg_executive_revenue_daily/ · agg_inventory_daily/ · agg_inventory_snapshot_daily/
│   ├── agg_vendor_company_daily/
│   ├── dim_products.parquet · dim_partners.parquet · dim_locations.parquet (+ categories/brands/taxes)
└── admin/
    ├── etl_queue.sqlite              # Streamlit enqueues; scheduler polls & executes (table: queue)
    ├── etl_state.json               # Last run timestamp + status
    └── logs/                        # etl_YYYYMMDD.log, scheduler.log
```

**I/O rules:** scheduler **writes** `raw/ clean/ star-schema/ admin/logs/ admin/etl_state.json`;
gunicorn is **read-only** on `star-schema/` via DuckDB `:memory:`; streamlit is read-only on
`star-schema/`+`admin/logs/` and **writes only** `admin/etl_queue.sqlite`.

---

## 6. ETL Reference (sources, tasks, business rules)

### 6.1 End-to-end flow
```
Odoo (RPC)  →  raw/ (Parquet)  →  clean/ (Parquet)  →  star-schema/ facts + dims  →  aggregates
                                                                                  ↓
                                                       DuckDB :memory: views  →  Dash pages
```

### 6.2 Odoo source tables

**Transactional**
| Source | Odoo model (filter) | Purpose |
|---|---|---|
| POS sales | `pos.order` (+ lines, payments) | Point-of-sale transactions |
| POS headers | `pos.order` `amount_paid` | Executive revenue (matches Odoo POS dashboard) |
| Sale orders | `sale.order` `amount_total` | Executive revenue (matches Odoo Sales dashboard) |
| Invoice sales | `account.move` (`out_invoice`, `posted`) | Customer invoices |
| Purchases | `account.move` (`in_invoice`, `posted`) | Vendor bills (cost source) |
| Purchase orders | `purchase.order` (+ `purchase.order.line`) | Service level, lead time, concentration |
| Inventory moves | `stock.move.line` | Inventory movement |
| Stock snapshot | `stock.quant` | On-hand levels |

**Dimensions:** `product.product` (incl. `standard_price`), `product.category`, `product.brand`,
`account.tax`, `res.partner` (incl. `parent_id` / `commercial_partner_id` for vendor rollup),
`stock.location` (`usage`).

### 6.3 Task registry (`etl/tasks.py`)
Plain functions mapped by string name (no Celery). Key groups: raw writers (`save_raw_*`), cleaners
(`clean_*`), star-schema loaders (`update_fact_*` / `update_invoice_sales_star_schema` / etc.),
dimension refresh (`refresh_dimensions`, `refresh_dim_partners`), cost/profit
(`update_product_cost_events`, `update_product_cost_latest_daily`, `update_sales_lines_profit`,
`update_profit_aggregates`, `update_sales_aggregates`), and `update_vendor_company_aggregate`.
Orchestration runs in `scheduler/main.py` (daily pipeline, range backfill, vendor aggregate, full
Odoo sync) and `etl/core/full_sync.py` (`sync_one_day`).

### 6.4 Core business rules
- **Cost rule:** "latest known cost **as-of** the sale date" — never a future cost. Per-product
  selection uses `ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY priority ASC, effective_date DESC)`
  where `effective_date <= target_date`.
- **Cost priority (M13):** 1) latest purchase cost ≤ date → 2) `dim_products.standard_price` →
  3) legacy/manual costs. Implemented in `etl/core/profit_calculator.py::_unified_costs()`
  (the Solo-Mode path; the old `etl_tasks._build_sales_lines_profit` was removed in R3).
  - **`standard_price` extraction (fixed 2026-06-09):** the **modular extractor**
    `etl/extract/dimensions.py` (used by the scheduler AND the Streamlit "Full Odoo Range Sync")
    now requests `standard_price` from `product.product` and writes it to `dim_products`. Previously
    only the now-removed legacy `etl_tasks.py` pulled it, so Solo-Mode-built `dim_products` had no cost column and
    margins regressed to ~100%. Both ingestion paths now populate `standard_price`.
- **Tax multiplier:** purchase `tax_id` 5/2 → 1.0×, 7/6 → 1.11×, default 1.0×.
- **Bonus exclusion:** drop purchase rows with `actual_price ≤ 0` or `quantity ≤ 0`.
- **Profit:** `gross_profit = revenue_tax_in − cogs_tax_in`.
- **POS line revenue:** `revenue = price_subtotal_incl` (already tax-inclusive net). `discount_amount`
  is preserved as a separate analytic field for Discount Impact — **do not** subtract it from
  `price_subtotal_incl` (that double-counts discounts).
- **Executive/Overview gross margin:**
  `(agg_executive_revenue_daily.total_revenue − agg_profit_daily.cogs_tax_in) / total_revenue`.
- **Inventory location pool (ledger parity):** internal-stock location set
  `{44, 8, 154, 155, 156, 53, 157, 158}`; filter via `dim_locations.usage = 'internal'` to drop
  virtual customer/supplier locations.
- **Sell-through (updated 2026-06-09):** denominator = `begin_on_hand + units_received`, where
  `units_received` is real inbound from `fact_inventory_moves` (dest internal, source non-internal) —
  **not** the inferred `end − begin + sold` identity, and use the latest single snapshot (not `<=`
  summation). **Inventory adjustments are EXCLUDED** from `units_received`: it counts only
  **supplier + production** inbound (`src.location_usage IN ('supplier','production')`), excluding any
  row where `inventory_adjustment_flag = TRUE` OR `movement_type = 'adjustment'` OR
  `src.location_usage = 'inventory'`. Adjustment inbound is kept separately as `units_adjustment_in`
  for diagnostics only (also reflected in `admin/pages/7_inventory_diagnostics.py`).
- **ABC (Pareto / value-based):** rank SKUs by **period sales value (`revenue`)** descending, take the
  running cumulative share of total value, then classify: Class A = first ~80% cumulative value,
  B = next up to ~95%, C = remaining ~5% long tail (uses `previous_cumulative_share` so a
  threshold-crossing SKU stays in the class it completes). This matches the standard value-based ABC
  (Pareso/80-20) method. The ABC page shows a **formula tooltip** (`_abc_formula_tooltip()` in
  `pages/inventory.py`). Recommended window ≥90 days for stable classes; short ranges are noisy.
- **Vendor rollup:** group by company via `vendor_commercial_partner_id` → `dim_partners.commercial_partner_id`
  → `parent_partner_id` → raw `vendor_id`. Contacts (e.g. Ryan/Feby/Aziz) roll up to the company
  (e.g. Lovani Beauty Indonesia PT, `commercial_partner_id = 1771`).

---

## 7. DuckDB Views & Dashboard Queries

Registered by `services/duckdb_connector.py::_create_views`:

**Fact views:** `fact_sales`, `fact_invoice_sales`, `fact_purchases`\*, `fact_inventory_moves`,
`fact_stock_on_hand_snapshot`, `fact_product_cost_events`, `fact_product_cost_latest_daily`,
`fact_product_beginning_costs`, `fact_product_legacy_costs`, `fact_product_costs_unified`,
`fact_sales_lines_profit`, `fact_pos_orders`, `fact_sale_orders`, `fact_purchase_orders`\*,
`fact_purchase_order_lines`, `fact_sales_all` (timestamp-preserving union for hourly queries).

**Aggregate views:** `agg_profit_daily`, `agg_profit_daily_by_product`, `agg_sales_daily`,
`agg_sales_daily_by_product`, `agg_sales_daily_by_principal`, `agg_vendor_company_daily`,
`agg_executive_revenue_daily`, `agg_inventory_snapshot_daily`, `agg_inventory_daily`.

**Dimension tables:** `dim_products`, `dim_partners`, `dim_locations`.

\* `fact_purchases` and `fact_purchase_orders` are **schema-aware compatibility views** that fall
back to `vendor_id` when old parquet lacks `vendor_commercial_partner_id`, so old partitions stay
readable instead of producing an empty view.

**Key query functions:** `query_sales_by_principal`, `query_sales_trends`, `query_hourly_sales_pattern`,
`query_top_products`, `query_revenue_comparison`, `query_hourly_sales_heatmap`, `query_overview_summary`,
`query_profit_summary`, `query_profit_trends`, `query_profit_by_product`, `query_profit_drilldown`,
`query_profit_revenue_by_category`, `query_inventory_snapshot`, `query_discount_impact`,
`query_market_basket_pairs`, `query_vendor_performance_summary`, `query_vendor_lead_time`,
`query_vendor_cost_trend`. All pre-aggregated queries run **< 50ms** in-memory.

---

## 8. Knowledge Graph (entities, components, strategy)

**Workstream:** `NK_20260602_migration_solo_render_0a1b`

### 8.1 Architecture patterns
| ID | Name | Status | Description |
|---|---|---|---|
| P1 | Celery Distributed Queue | ⛔ REMOVED | Replaced by single-process scheduler; all Celery code deleted in R3 (2026-06-09). |
| P2 | Render Solo Mode (original) | ⛔ REVISED | Re-targeted to Oracle Cloud Free Tier. |
| P3 | **Local-First Solo Mode** | ✅ ACTIVE | 1 container, supervisord, 3 processes, bind-mounted data lake. |
| P4 | Oracle Cloud Free Tier Deploy | ✅ VERIFIED | ARM 4 OCPU + 24GB RAM confirmed sufficient. |

### 8.2 Components
| ID | Name | Status | Current State |
|---|---|---|---|
| C1 | ETL God File | ✅ REMOVED | Logic fully in modular `etl/` package; `etl_tasks.py` + `etl/pipelines/*` (Celery) **deleted** in R3 (2026-06-09). |
| C2 | DuckDB Connector | ✅ REWRITTEN | Pure in-memory, no singleton, recursive globbing, schema-aware compat views. |
| C3 | ETL Admin UI | ✅ DELETED | Replaced by Streamlit `admin/` pages. |
| C4 | Metrics Services | ✅ OPTIMIZED | Single DuckDB conn, OOM-safe. |
| C11 | Python Scheduler | ✅ ACTIVE | Daemon w/ backfill range + Admin IPC; `ensure_queue_schema()` self-heals queue table. **R2 (2026-06-09):** daily + backfill now delegate to `etl/core/full_sync.py`, so scheduled runs cover executive/vendor/inventory aggregates (no more stale Overview/Vendor/Super-Inventory between manual syncs). |
| C12 | Executive Revenue ETL | ✅ ACTIVE | `etl/core/executive_aggregator.py` → `agg_executive_revenue_daily`; surfaced on `pages/home.py` ("Executive Overview"). No separate `pages/executive.py`. |
| C13 | Super Inventory Agg | ✅ ACTIVE | `etl/core/inventory_aggregator.py` builds `agg_inventory_daily` + `agg_inventory_snapshot_daily`; snapshot fast-path < 2s. |
| C14 | Profit COGS Rebuilder | ✅ ACTIVE | `scripts/rebuild_profit_with_standard_price.py`; as-of-date cost lookup (purchase > standard_price > legacy). |
| C15 | Vendor Company Rollup | ✅ ACTIVE | `dim_partners` parent/commercial fields + `vendor_commercial_partner_id` on purchase facts. |
| C16 | Vendor Company Aggregate | ✅ ACTIVE | `etl/core/vendor_aggregator.py` → `agg_vendor_company_daily`; Admin page `5_vendor_aggregates.py`. |
| C17 | ABC Pareto Classifier | ✅ ACTIVE | Value-based ABC: cumulative sales-value thresholds A≈80% / B≈95% / C tail in `services/inventory_metrics.py` (confirmed correct method 2026-06-09). ABC page has a formula tooltip. |
| C23 | Sell-Through Receipts (adjustment-free) | ✅ ACTIVE | `get_sell_through_analysis()` `units_received` = supplier + production inbound from `fact_inventory_moves` (dest internal); **excludes** inventory adjustments (kept as `units_adjustment_in`). Mirrored in `admin/pages/7_inventory_diagnostics.py`. |
| C24 | Dim Cost Extraction | ✅ FIXED 2026-06-09 | `etl/extract/dimensions.py` now pulls `standard_price` (used by scheduler + Streamlit full sync), preventing ~100% margin regression. |
| C18 | Full Odoo Range Sync | ✅ ACTIVE | Admin `6_full_odoo_sync.py` queues `full_odoo_range_sync`; `etl/core/full_sync.py` runs all datasets Celery-free. |
| C19 | Inventory Diagnostics Admin | ✅ ACTIVE | Admin `7_inventory_diagnostics.py`: actual inbound vs old inferred formula. |
| C20 | Vendor Metrics Service | ✅ ACTIVE | `services/vendor_metrics.py` — pandas wrappers w/ empty-DataFrame fallbacks for `pages/vendor_performance.py`. |
| C21 | Full Odoo Sync Orchestrator | ✅ ACTIVE | `etl/core/full_sync.py::sync_one_day`; never imports `etl_tasks.py`. |
| C22 | Plain TASK_REGISTRY | ✅ ACTIVE | `etl/tasks.py` string→function map; Celery/Redis removed. |

### 8.3 Technologies
| ID | Name | Role | Status |
|---|---|---|---|
| T5 | DuckDB (in-memory) | Dashboard query only | ✅ ACTIVE |
| T6 | Python `schedule` | Cron replacement | ✅ ACTIVE |
| T7 | Streamlit | Admin UI framework | ✅ ACTIVE |
| T8 | supervisord | Process manager | ✅ ACTIVE |
| T10 | Polars | ETL transformation | ✅ ACTIVE |

### 8.4 Strategic entities
| ID | Goal | Data Source | Outcome |
|---|---|---|---|
| S1 | Smart Procurement | `fact_purchases` + `agg_sales` | Buying decisions |
| S2 | Pricing Strategy | `fact_sales_lines_profit` | Margin optimization |
| S3 | Promo Effectiveness | POS `discount_amount` | Lift analysis |
| S4 | Stock Balancing | `agg_inventory_daily` | Slow-moving management |
| S5 | Vendor Reliability | `agg_vendor_company_daily` + PO/bill facts | Concentration, service level, lead time |
| S6 | ABC Prioritization | `agg_sales_daily_by_product` | Pareto A/B/C replenishment alerts |

---

## 9. Milestone History

> Narrative record. Where it conflicts with §3 Ground Truth, §3 wins. (Note: "52/52 tests" below is a
> historical M12 figure — current count is **152**.)

### Migration phases (Solo Mode)
| Phase | Description | Status |
|---|---|---|
| 0 | Foundation & Audit | ✅ COMPLETE |
| 1 | ETL Package Extraction | ✅ COMPLETE |
| 2 | Streamlit Admin UI | ✅ COMPLETE |
| 3 | Dashboard Decoupling | ✅ COMPLETE |
| 4 | Validation & Hardening | ✅ COMPLETE |
| 5 | Documentation & Pack | ✅ COMPLETE |

### Feature milestones
| Milestone | Status | Date |
|---|---|---|
| M0–M9 — MVP & optimizations | existing | 2025–2026 |
| M10 — Render→Solo Mode migration | ✅ VALIDATED | 2026-06-04 |
| M11 — Executive Revenue ETL v1 | ✅ COMPLETE | 2026-06-05 |
| M12 — Super Inventory Aggregation + UI validation/chart fixes | ✅ COMPLETE | 2026-06-05/06 |
| M13 — `standard_price` ETL verification & Profit COGS rebuild | ✅ COMPLETE | 2026-06-07 |
| M14 — Market Basket, Discount Impact, Vendor Performance ETL & UI | ✅ COMPLETE | 2026-06-07 |
| M15 — Alert Detection (Stock-Out Risk + Dead-Stock Spike) + full Feb data | ✅ COMPLETE | 2026-06-07 |
| M15-A — Vendor Sell-Through | ❌ DITCHED (per user) | — |
| M16 — Vendor Company Rollup + Aggregate Fast-Path + ABC Pareto | ✅ CODE COMPLETE / server rebuild required | 2026-06-08 |

**M11 — Executive Revenue ETL v1.** Header-level extraction of `pos.order.amount_paid` +
`sale.order.amount_total` → `fact_pos_orders` / `fact_sale_orders` → `agg_executive_revenue_daily`
(built by `etl/core/executive_aggregator.py`). Overview joins executive revenue with
`agg_profit_daily` (COGS) for accurate margin. Validated 1 Jun 2026: POS 3,327 txns = 463,190,155;
SO 1 = 810,000; combined 464,000,155 (match).

**M12 — Super Inventory Aggregation.** `agg_inventory_daily` + `agg_inventory_snapshot_daily` with
exact pool-logic parity to `_query_location_ledger_deltas_sql`. `get_stock_levels_ledger()` fast-path
reads the snapshot (~100–200ms) instead of scanning all moves (SIGKILL risk). Parity tests 7/7.
Sales/profit DuckDB query audit fixed: `fact_sales_all` timestamp truncation, `dim_products` fallback
schema, missing `ensure_duckdb_view_groups`, and `profit_charts` vectorized-ternary bug.

**M13 — standard_price & Profit COGS.** `dim_products` pulls `standard_price` (55,830 / 75,869 > 0).
Fixed as-of-date cost lookup (purchase ≤ date → standard_price → legacy) in ETL + rebuild script.
Overview 10 Feb 2025: margin corrected **100% → 12.4%** (COGS Rp 217,118,238 on revenue Rp 247,720,360).

**M14 — Market Basket / Discount Impact / Vendor Performance.** `query_market_basket_pairs`
(pairwise self-join, top-100 by qty), `query_discount_impact` (uplift when `discount_amount > 0`),
new PO extractor + `fact_purchase_orders` / `fact_purchase_order_lines`, vendor queries
(service level, lead time, cost trend), and `pages/vendor_performance.py`. PO backfill PoC week:
86 orders / 1,736 lines; top vendor Swastika Anggun Indonesia CV (14.38% share, 100% service level).

**M15 — Alerts + full February.** Stock-Out Risk and Dead-Stock Spike alert cards on
`pages/inventory.py`; full Feb 2025 backfill (~237K `fact_sales` lines, ~96K agg rows, 28 snapshots).
Inventory DSI (median days-of-cover) KPI added.

**M16 — Vendor Company Rollup + Aggregate Fast-Path + ABC Pareto (2026-06-08).** Company-level vendor
rollup via `commercial_partner_id`; `agg_vendor_company_daily` fast-path with raw fallback; Admin
tooling (`5_vendor_aggregates.py`); ABC switched to Pareto 80/95. Hotfixes the same day: POS
`discount_amount` preserved in clean output (+ `0.0` injection for old partitions); POS margin
double-subtract fixed (`revenue = price_subtotal_incl`); full-sync cost fallback fixed to include
`standard_price` (was producing ~99% margin); sell-through `units_received` switched to actual
inbound moves; Inventory Diagnostics Admin page added; queue-schema self-heal
(`ensure_queue_schema()`) + Health page **Repair Queue Schema** button.
Live smoke test confirmed Lovani rollup (contacts → `commercial_partner_id = 1771`) on 2025-02-28.

---

## 10. Operations Runbook

> Solo Mode commands. (Old Celery/Redis commands from the previous DOCUMENTATION.md are obsolete.)

```bash
# Bring up / rebuild the stack
docker-compose up -d --build

# Restart individual processes inside the container
docker-compose exec nkdash supervisorctl restart gunicorn scheduler streamlit

# Logs
docker-compose logs -f nkdash
# (per-day ETL logs live in /data-lake/admin/logs/)

# Production validator
docker-compose exec nkdash python3 tests/phase4_production_validator.py

# Run the test suite
docker-compose exec nkdash pytest tests/ -q
```

**Manual ETL / backfill** — use the Streamlit Admin (`:8501`) to enqueue tasks, or:
```bash
# Refresh partner dimension (sample filter optional)
python scripts/refresh_dim_partners.py --sample "Lovani"

# Build vendor company aggregate for a range
python scripts/build_vendor_company_aggregates.py --start 2025-02-01 --end 2025-02-28 --refresh-partners

# One-day Odoo vendor smoke test (needs full ODOO_* env vars)
python scripts/test_vendor_partner_ids_2025_02_10.py
```

**Repair the IPC queue table** (if scheduler logs `no such table: queue` and code is not yet patched):
```bash
docker-compose exec nkdash python3 - <<'PY'
import sqlite3, os
os.makedirs('/data-lake/admin', exist_ok=True)
conn = sqlite3.connect('/data-lake/admin/etl_queue.sqlite')
conn.execute('''CREATE TABLE IF NOT EXISTS queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_type TEXT NOT NULL, target_date TEXT,
    status TEXT DEFAULT 'pending', created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)''')
conn.commit(); conn.close()
PY
docker-compose exec nkdash supervisorctl restart scheduler
```

**Validate data volume:**
```bash
docker-compose exec nkdash python3 -c "import polars as pl; \
print(pl.scan_parquet('/data-lake/star-schema/fact_sales/**/*.parquet').collect().height)"
```

More: `docs/runbook.md` (operational), `docs/ORACLE_CLOUD_DEPLOY.md` (cloud deploy),
`TROUBLESHOOTING.md` (issue catalog).

---

## 11. Open Items / Blockers

1. **Historical purchase-fact rebuild (M16):** existing `fact_purchases` / `fact_purchase_orders`
   partitions don't physically contain `vendor_commercial_partner_id`. Rebuild/reload the purchase
   facts for the target period, then rebuild `agg_vendor_company_daily`, for full company-level
   correctness. (Code is complete; this is a data/server action.)
2. **Purchase data backfill for COGS/margin:** accurate unit costs require historical vendor bills
   to be processed.
3. **Sandbox file-size caveat:** large star-schema fact files can be dropped by the dev sandbox
   snapshot cap (~128 MB). Not a code bug; regenerate snapshots/aggregates as needed. (The committed
   `data-lake/` is intentionally sparse — sample partitions only.)

---

## 12. Changelog

- **v5.3 — 2026-06-09 (Reconciliation R3).** **Dead Celery code removed + cosmetic drift.**
  Deleted `etl_tasks.py` (hard-imported Celery, which isn't installed) and the `etl/pipelines/`
  package; removed the Celery/Docker GUI runners (`etl_runner.py`, `detl_runner.py`, `manage-etl.bat`)
  and 21 `scripts/*` that depended on `etl_tasks`. Migrated `scripts/build_vendor_company_aggregates.py`
  to the modular path. Deleted `tests/test_profit_etl.py` (legacy private-fn imports; modular
  equivalents live in `etl/core/profit_calculator.py`). Updated `etl/__init__.py` docstring and the
  `pages/executive.py` test docstring (no such file — Executive Overview is `pages/home.py`). Runtime
  (gunicorn/streamlit/scheduler) was already Celery-free, so no behavior change.
- **v5.2 — 2026-06-09 (Reconciliation R2).** **Daily pipeline completeness fix.**
  `scheduler/main.py::run_full_daily_pipeline` now delegates to `etl/core/full_sync.py::sync_one_day`
  (and `run_backfill_pipeline` → `run_full_range_sync`), eliminating the gap where the automated daily
  run skipped executive revenue, vendor, and inventory aggregates (those used to refresh only via the
  manual Streamlit full sync). Removed the duplicated inline pipeline + now-unused imports. Added 4
  delegation/coverage guard tests (suite 9/9 pass).
- **v5.1 — 2026-06-09 (Reconciliation R1).** Four inventory/cost fixes:
  1. **ABC** confirmed correct (value-based cumulative 80/95); added formula **tooltip** on the ABC page.
  2. **"Days of Cover" / "DSI" / "Days Left" → "Days of Sales"** across all UI labels (internal field
     `days_of_cover` retained — see Terminology note in §3).
  3. **Sell-through `units_received`** now excludes inventory adjustments (supplier + production only);
     adjustments kept as `units_adjustment_in`; propagated to charts, inventory page, and the Streamlit
     diagnostics page.
  4. **`etl/extract/dimensions.py`** now extracts `standard_price` (scheduler + Streamlit full sync),
     fixing the cost-fallback gap that caused ~100% margins.
  New tests: `tests/test_reconciliation_2026_06_09.py` (5/5 pass).
- **v5.0 — 2026-06-09 (Consolidated SSOT).** Merged `README.md`, `DOCUMENTATION.md`, and
  `MIGRATION/knowledge_graph.md` into this single canonical document. README is now a pointer;
  DOCUMENTATION.md and knowledge_graph.md removed (history in git + `docs/archive/`). Rewrote the
  ETL/runbook sections to Solo Mode (removed obsolete Celery/Redis instructions). Knowledge graph
  is now §8; ETL reference §6; ground truth §3.
- **v4.2 — 2026-06-09 (Codebase Reconciliation).** Corrected stale facts vs the actual code:
  test count is **152** (not 52); no `pages/executive.py` (Executive Overview = `pages/home.py`);
  documented `services/vendor_metrics.py`, `etl/core/executive_aggregator.py`, `etl/core/full_sync.py`;
  full DuckDB view set; plain-function `TASK_REGISTRY` (Celery fully removed).
- **v4.1 — 2026-06-08.** Vendor Company Rollup, vendor aggregate fast-path / Admin tooling, ABC Pareto.
- **v3.1 — 2026-06-02.** (See `docs/ssot_changelog.md` for the full pre-consolidation trail.)
```

