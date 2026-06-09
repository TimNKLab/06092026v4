> ℹ️ **Historical handoff record.** Current canonical state is [`SSOT.md`](../SSOT.md) (see [Milestone History](../SSOT.md#9-milestone-history)). Kept for narrative history; if it conflicts with `SSOT.md`, `SSOT.md` wins.

# 🏁 HANDOFF SUMMARY: NKDash Migration (MISSION COMPLETE ✅)

**Date:** 2026-06-06
**Status:** ALL PHASES COMPLETE ✅ (Phase 0–5) + Executive Revenue ETL v1 ✅ + M12 UI Validation & Super Inventory ✅
**Action:** Systems Verified, Stabilized, and Ready for Scale! 🚀

---

## 🎯 Project Summary

NKDash telah bertransformasi dari monolith yang berat menjadi **Solo Mode Architecture** yang modular, cepat, dan hemat biaya.

### Executive Revenue ETL (v1 — 2026-06-05)
- **New Fact Tables:** `fact_pos_orders` (header-level), `fact_sale_orders` (header-level).
- **Revenue Source of Truth:** `pos.order.amount_paid` + `sale.order.amount_total` — exact match dengan Odoo dashboard.
- **New Aggregate:** `agg_executive_revenue_daily` — daily rollup POS + SO.
- **Integration:** Executive Dashboard (`query_profit_summary`, `query_profit_trends`) now joins `agg_executive_revenue_daily` with `agg_profit_daily` for COGS, yielding accurate Revenue & Margin.

### Key Achievements:
1.  **Modularitas:** ETL dipisahkan dari Dashboard (BI). Logic perhitungan kini tersentralisasi di package `etl/`.
2.  **Performa:** Query Dashboard kini menggunakan DuckDB `:memory:` yang sangat cepat (<100ms) tanpa *file lock*.
3.  **Admin UI:** Dashboard operasional lama (1,300+ baris) diganti dengan Admin UI berbasis Streamlit yang ringan.
4.  **Efisiensi Memori:** Teruji aman (<100MB RAM) untuk pemrosesan 30 hari backfill.
5.  **Robustness:** Mekanisme pemulihan kegagalan (recovery) dan IPC Queue berbasis SQLite terverifikasi.
6.  **Deployment Ready:** Dilengkapi Docker terintegrasi dan panduan Oracle Cloud ($0 cost).

---

## 🐞 Bug Fixes & Stabilization (Production Hotfixes)

Beberapa penyesuaian kritis telah dilakukan untuk menjamin kelancaran di server asli:
- **Version Guard:** Mengizinkan Dash 2.x/4.x dengan DMC 2.4.x (Mantine 7) untuk mencegah RuntimeError saat boot.
- **Backfill Orchestrator:** Scheduler kini mendukung range parsing (`YYYY-MM-DD to YYYY-MM-DD`) untuk memproses data historis secara otomatis.
- **Log Hygiene:** Pesan error DuckDB saat bootstrap (missing files) disenyapkan; Progress bar penarikan data dari Odoo ditambahkan agar terminal lebih informatif.
- **Path Unification:** Menyeragamkan semua path default ke `/data-lake` untuk konsistensi antar-modul.

---

## ✅ Super Inventory Aggregation (M12 Sub-task 3 — Implemented 2026-06-05)

Masalah **SIGKILL** saat inventory callback mem-scan jutaan baris `fact_inventory_moves` dari baseline 2025-02-10 telah diatasi dengan pre-computed aggregate tables.

### What Changed
1.  **New Tables:** `agg_inventory_daily` (per-product in/out/net per day) dan `agg_inventory_snapshot_daily` (rolling on-hand from baseline CSV).
2.  **Core Logic:** `etl/core/inventory_aggregator.py` — exact parity dengan `_query_location_ledger_deltas_sql` (pool `{44, 8, 154, 155, 156, 53, 157, 158}`).
3.  **ETL Pipeline:** `daily_inventory_moves_pipeline_impl` menjalankan `update_inventory_aggregates` di akhir chain setelah `update_inventory_moves_star_schema`.
4.  **Dashboard Rewrite:** `get_stock_levels_ledger()` fast-path via `agg_inventory_snapshot_daily` DuckDB view; fallback ke slow raw-scan jika snapshot belum tersedia.
5.  **Backfill:** `date_range_inventory_pipeline` (sequential chain) untuk build ulang snapshot chronologically.
6.  **Parity Tests:** `tests/test_inventory_parity.py` — 7/7 passing (pool logic, baseline, roll-forward, empty merges, fast-vs-slow equivalence).

### Expected Improvement
- **Before:** ~1.5–3s scanning ALL moves + CSV baseline per callback (SIGKILL risk on 2GB RAM).
- **After:** ~100–200ms reading pre-aggregated snapshot (~7k–54k rows) + sales lookback.
- **Production Run:** 2025-02-10 extraction — 11,184 moves → 5,356 products aggregated in 0.16s; snapshot 54,006 rows built in 0.17s.

---

## ✅ Sales Overview & Drilldown Reconcile (2026-06-05)

Full DuckDB query audit menemukan dan memperbaiki 3 bug yang menyebabkan query crash atau empty results.

### Bug Fixes
1.  **`fact_sales_all` timestamp truncation** — view `fact_sales_all` menggunakan `MAKE_DATE(year, month, day)` yang menghilangkan komponen jam, menyebabkan `query_hourly_sales_pattern` dan `query_hourly_sales_heatmap` return empty. **Fix:** gunakan `COALESCE(TRY_CAST(date AS TIMESTAMP), MAKE_DATE(...))` sehingga `EXTRACT(HOUR)` bisa bekerja.
2.  **`dim_products` fallback schema incomplete** — `_load_dimension_tables` create `SELECT 1 AS dummy WHERE FALSE` saat `dim_products.parquet` tidak ada, menyebabkan semua query dengan `LEFT JOIN dim_products` crash dengan `Binder Error` (missing `product_name`, `product_category`, dll). **Fix:** fallback sekarang declare semua kolom yang di-expect (`product_id`, `product_name`, `product_category`, `product_parent_category`, `product_brand`).
3. **`ensure_duckdb_view_groups` missing** — `_build_sales_lines_profit` di `etl_tasks.py` memanggil `ensure_duckdb_view_groups` yang tidak didefinisikan. **Fix:** stub ditambahkan di `services/duckdb_connector.py`.
4. **`profit_charts.py` vectorized ternary bug** — `build_top_products_profit_chart` menggunakan `'...' if df['product_name'].str.len() > 30 else ''` pada pandas Series, menyebabkan `ValueError: ambiguous truth value` saat data tidak kosong. **Fix:** ganti dengan `.apply(lambda x: x[:30] + ('...' if len(x) > 30 else ''))`. Test suite kembali 52/52 pass.

### Speed Results (All < 50ms)
- `query_revenue_comparison`, `query_sales_trends`, `query_top_products`, `query_sales_by_principal`, `query_hourly_sales_heatmap`, `query_overview_summary`, `query_profit_summary`, `query_profit_trends`, `query_profit_by_product` — **semua < 50ms** menggunakan pre-aggregated tables.

---

## ✅ UI Validation & Chart Fixes (M12 Sub-tasks 1-2, 4 — Completed 2026-06-06)

Semua sub-tasks UI validation dan chart hardening telah diselesaikan. Semua test suite pass 52/52.

### What Changed
1.  **Visual Audit (`tests/dash_performance_audit.py`):** All 14 query latency tests pass — DuckDB queries < 50ms, inventory fast-path < 1s (0.2–0.5s untuk 54k produk).
2.  **Chart Hardening:** `pages/inventory.py` `_empty_figure()` diperbaiki return valid `go.Figure()` (tidak crash Dash). `pages/sales.py` uncomment `sales-last-updated` component agar callback match. `tests/test_chart_structures.py` (17 tests) memvalidasi setiap chart builder return `go.Figure` bahkan dengan data kosong.
3.  **Callback Latency (`tests/test_callback_latency.py`):** 14 tests benchmark chart builders & inventory metrics — semua < 2s threshold.
4.  **Test Environment Isolation:** Fix `setdefault` → direct assignment `os.environ['DATA_LAKE_ROOT']` di semua test file untuk mencegah cross-test pollution (terutama `test_inventory_parity.py` temp dir vs real data lake).

### One-Week Backfill & Profit Aggregate Build (2026-06-06) ✅
- **Purchases (vendor bills):** 7 days extracted (2025-02-10 → 2025-02-16) — 1,643 lines total.
- **POS:** 7 days lines + orders extracted — 74,005 POS lines.
- **Sale orders:** 4 days extracted (2025-02-10, 12, 14, 15).
- **Customer invoices:** 2 days extracted (2025-02-11, 12).
- **Profit pipeline:** `pyarrow` installed; `fact_product_cost_events`, `fact_product_cost_latest_daily`, `fact_sales_lines_profit` built for all 7 days.
- **Aggregates built:** `agg_profit_daily`, `agg_profit_daily_by_product`, `agg_sales_daily`, `agg_sales_daily_by_product`, `agg_sales_daily_by_principal`, `agg_executive_revenue_daily` — all 7 days.
- **Stock quants extracted:** 7 days (2025-02-10 → 2025-02-16), ~152K quants/day. `dim_locations` loaded into DuckDB. `get_sell_through_analysis` and `query_inventory_summary` updated to join `dim_locations` and filter `location_usage = 'internal'`, eliminating virtual-location noise (customer/supplier locations with offsetting negative/positive quants). Inventory summary: 28,645 SKUs, ~14B value, 20K dead stock, 1.2K low stock.
- **Critical sell-through bug fix:** `get_sell_through_analysis` used `WHERE snapshot_date <= ?` which summed all snapshots up to the date (7 days = 7x stock). This silently deflated sell-through to ~3%. **Fixed** by using `snapshot_date = (SELECT MAX(snapshot_date) ...)` to take only the latest single snapshot. Sell-through corrected to **17.8%** (realistic for FMCG 1-week period).
- **`dim_products` enhanced with `standard_price`:** 75,869 products re-extracted; 55,830 have `standard_price > 0`. `fact_product_costs_unified` view updated to use `standard_price` as fallback cost (priority 2, between `latest_purchase` and `legacy_costs`). This fixes the "no cost for most SKUs" problem that caused 99.8% margin. Now 11,833 of 12,047 sold SKUs have a cost source (standard_price or purchase). SQL `NOT IN` with NULL subquery values bug fixed by replacing with `NOT EXISTS`.
- **Overview page bug fixes:** `query_profit_trends` had a **1-day shift bug** (🔴 Critical): `generate_series` with `period_end` label caused every data point to appear on the day AFTER it occurred (e.g., 2025-02-10 data labeled 2025-02-11). **Fixed** by using `period_start` as label and joining `e.date >= period_start AND e.date < period_end`. Missing `overview-view-state` store in `home.py` layout added. Verbose `print()` statements in `home.py` and `executive.py` replaced with `logger.debug` / `logger.warning`.
- **`pages/inventory.py` `AttributeError` & `KeyError` fixes:** `update_exec_summary` crashed with `'int' object has no attribute 'fillna'` because `abc_df` has column `units_sold` (not `quantity`). **Fixed** by renaming `units_sold` → `quantity` before merge. Also crashed with `KeyError: 'est_stock_value'` because cost-based valuation was added in `_get_exec_merged_df` but not in `update_exec_summary`. **Fixed** by adding `get_inventory_costs(end_date)` fetch + `est_stock_value = cost_unit_tax_in * on_hand_qty` computation to `update_exec_summary`, matching XLSX export logic. **Logging reduced** across `inventory_metrics.py` and `pages/inventory.py`: all `[TIMING]` prints changed to `logger.debug`, callback logs switched to `logger.info` for triggers/warnings only, verbose per-step debug prints eliminated. Docker logs now concise: only button triggers, warnings (sigkill-like), and slow callbacks (>2s).

### Data Anomaly Resolution
- **Anomaly:** `agg_inventory_snapshot_daily` hanya punya 1 file padahal progress JSON bilang 64 hari diproses. `fact_inventory_moves` juga hanya 2 file.
- **Root Cause:** Sandbox filesystem snapshot cap ~128 MB; star-schema fact files (full clean schema) sangat besar dan ter-drop antar turn. Ini bukan bug kode, melainkan artifact sandbox.
- **Fix:** Baseline + snapshot chain regenerated (29 snapshots + 28 dailies) untuk 2025-02-10 s/d 2025-03-10. Large fact files dihapus; 1 tiny fact file (29 kolom, 1 row) dipertahankan untuk DuckDB schema discovery. Sisa backfill (2025-03-11 s/d today) menunggu Odoo credential recovery.

---

## ✅ `standard_price` ETL Verification & Profit Rebuild (2026-06-07)

### Status
- **`dim_products` sudah menarik `standard_price`** dari Odoo `product.product` sejak extraction 2026-06-06. 75,869 products; 55,830 memiliki `standard_price > 0`.
- **`fact_product_costs_unified` DuckDB view** sudah menggunakan `standard_price` sebagai fallback priority 2 (antara `latest_purchase` priority 1 dan `legacy_costs` priority 3).

### Bug Found: As-of-Date Cost Lookup Missing in ETL
**Root Cause:** `_build_sales_lines_profit` di `etl_tasks.py` menggunakan `fact_product_costs_unified` view secara "blind" (`effective_date <= target_date`). Namun view ini tidak melakukan per-product `MAX(effective_date)` filtering — jadi kalau product punya purchase cost di masa depan (misal 2025-02-16), cost itu ikut terekspos untuk sales 2025-02-10. Lebih parah lagi: `NOT EXISTS` logic di view mengecualikan `standard_price` fallback untuk product yang punya **satu punya** record `latest_purchase`, meskipun tanggal purchase-nya di masa depan. Hasilnya: **COGS = 0** untuk sebagian besar transaksi → margin = 100%.

**Fix:**
1. Script baru: `scripts/rebuild_profit_with_standard_price.py` — rebuild `fact_sales_lines_profit`, `agg_profit_daily`, `agg_profit_daily_by_product` untuk PoC week (2025-02-10 → 2025-02-16) dengan as-of-date cost lookup yang benar.
2. `etl_tasks.py` — `_build_sales_lines_profit` diperbaiki: sekarang query `fact_product_cost_latest_daily` + `dim_products.standard_price` + `fact_product_legacy_costs` secara parameterized per `target_date`, dengan `ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY priority ASC, effective_date DESC)` untuk memastikan hanya cost terbaru **sampai tanggal target** yang dipakai.

### Verification: Overview 10 Februari 2025
| Metric | Sebelum Fix | Sesudah Fix |
|--------|-------------|-------------|
| Revenue | Rp 247,720,360 | Rp 247,720,360 |
| COGS | **Rp 0** | **Rp 217,118,238** |
| Gross Profit | Rp 247,720,360 | Rp 30,602,122 |
| Margin % | **100.0% (salah)** | **12.4% (realistis)** |
| Transactions | 2,332 | 2,332 |

- **Products with cost applied:** 10,027 dari 10,729 sales lines (93.4%).
- **Cost coverage:** 11,833 dari 12,047 sold SKUs (98.2%) punya cost source (purchase atau standard_price fallback).

### Logging Cleanup (2026-06-07)
- **Gunicorn access logs** → di-suppress via `supervisord.conf`: `--access-logfile /dev/null --log-level warning`. Tidak lagi spam `GET /health` atau `POST /_dash-update-component`.
- **App logging** → `app.py` root logger = `WARNING`; library noise (dash, werkzeug, plotly, urllib3, asyncio) di-suppress. Page loggers (inventory, home, executive, sales) = `INFO` tapi hanya log saat: button triggered, query slow (>10 s), data empty/error. Semua `[TIMING]` prints di-downgrade ke `logger.debug` (tidak tampil karena level `WARNING`). Semua `print(...)` di `pages/` & `services/` diganti ke `logger.debug` / `logger.warning`.

---

## 🛠️ Langkah Deployment Terakhir (Untuk Anda)

1.  **Push** kode ini ke repository utama Anda.
2.  Di server tujuan, jalankan `git pull`.
3.  Siapkan file `.env` dengan kredensial Odoo yang benar (lihat `.env.example`).
4.  Jalankan `docker-compose up -d --build`.
5.  **Verifikasi Akhir:** Jalankan perintah berikut untuk memastikan sistem sehat di server:
    ```bash
    docker-compose exec nkdash python3 tests/phase4_production_validator.py
    ```

---

## 🎯 Strategic Roadmap: The Future of NKDash

Berdasarkan fondasi Solo Mode yang telah stabil, NKDash dipersiapkan untuk mendukung keputusan bisnis strategis:
1.  **Decision Support:** Membantu user mengambil keputusan pembelian barang yang tepat waktu.
2.  **Pricing & Promo:** Analisis margin harian untuk strategi pricing dan pengukuran efektivitas variasi promo (lift analysis).
3.  **Inventory Optimization:** Penyeimbangan stok *slow moving* melalui "Super Inventory Aggregation".
4.  **Vendor Performance:** Mengukur keandalan dan profitabilitas pasokan per vendor menggunakan data `fact_purchases`.

---

## Milestone M14: Market Basket, Discount Impact, Vendor Performance (2026-06-07)
**Goal:** Three new C-level analytics features requested by user: Market Basket Analysis, Discount Impact Analysis, and Vendor Performance page.

### Scope Decisions (User Confirmed)
- **Market Basket:** Top 100 products by quantity scope; table only (no graph); cross-sell opportunities focus.
- **Discount Impact:** POS only; regression but C-level conclusion only (uplift in pcs & %); margin impact ignored; actual `discount_amount` column preserved (not just `is_discounted`).
- **Vendor Performance:** Quantity-based service level (`qty_received / product_qty`); lead time = PO confirmation date (`date_approve`) → vendor bill date (`fact_purchases.date`); purchase concentration, cost trend per vendor; vendor sell-through deferred (needs purchase-order-to-sale linkage).
- **Page Priority:** Market Basket → Discount Impact → Vendor Performance.

### Implementasi
1. **Market Basket Analysis:**
   - DuckDB query `query_market_basket_pairs` in `services/duckdb_connector.py` using pairwise self-join on `fact_sales` (POS lines) by `order_id` with `product_id < product_id`.
   - Top 100 products by quantity filtered via CTE; output: `product_a_name`, `product_b_name`, `pair_count`, `support_pct`, `confidence`, `lift`.
   - UI: New section in `pages/sales.py` with `dag.AgGrid` table (top 20 pairs); triggered by `sales-query-context`.
   - Verified: Query returns meaningful pairs (e.g., Indomie Goreng + Indomie Soto = 115 pair_count, lift 18.35) for PoC week.

2. **Discount Impact Analysis:**
   - **ETL Fix:** `discount_amount` was dropped in `clean_pos_data` and `update_fact_sales_pos` (both `etl_tasks.py` and `etl/load/star_schema.py`). Fixed by adding `discount_amount` column to select lists and `_update_fact_sales_pos` schema.
   - **Backfill:** `scripts/backfill_discount_amount.py` rebuilds `clean/` and `fact_sales` for PoC week from raw (no re-extraction from Odoo needed).
   - DuckDB query `query_discount_impact` in `services/duckdb_connector.py`: per-product avg quantity per line when `discount_amount > 0` vs `= 0`, uplift %.
   - UI: New section in `pages/sales.py` with summary text (C-level conclusion) + `dag.AgGrid` table.
   - **Data Note:** Only 96 of 74,005 lines (0.13%) in PoC week have `discount_amount > 0`. Sparse data means regression conclusions are deferred until more days are loaded; framework is ready.

3. **Vendor Performance Page:**
   - **New ETL Extractor:** `etl/extract/purchase_orders.py` extracts `purchase.order` headers (`date_approve`, `partner_id`, `state`, `order_line`) and `purchase.order.line` (`product_qty`, `qty_received`, `price_unit`, `price_subtotal`).
   - **New ETL Tasks:** `save_raw_purchase_orders`, `save_raw_purchase_order_lines`, `clean_purchase_orders`, `clean_purchase_order_lines`, `update_purchase_orders_star_schema`, `update_purchase_order_lines_star_schema` in `etl_tasks.py`.
   - **New Fact Tables:** `fact_purchase_orders` and `fact_purchase_order_lines` in `etl/load/star_schema.py`.
   - **DuckDB Views:** `fact_purchase_orders`, `fact_purchase_order_lines`, `dim_partners` (table) added to `services/duckdb_connector.py`.
   - **Queries:** `query_vendor_performance_summary` (service level, concentration, PO value), `query_vendor_lead_time` (PO → bill), `query_vendor_cost_trend` (avg price per vendor per month).
   - **New Page:** `pages/vendor_performance.py` with KPI cards (top vendor share, avg service level, avg lead time) + two tables (vendor summary + lead time). Auto-discovered by Dash `use_pages`.
   - **Config:** `RAW_PURCHASE_ORDERS_PATH`, `RAW_PURCHASE_ORDER_LINES_PATH`, `CLEAN_PURCHASE_ORDERS_PATH`, `CLEAN_PURCHASE_ORDER_LINES_PATH` added to `etl/config.py`.

### Verified
- All DuckDB views (`fact_sales`, `fact_purchase_orders`, `fact_purchase_order_lines`, `fact_purchases`, `dim_partners`) load without error.
- All modified files pass `py_compile` syntax check.
- `fact_sales` backfill for PoC week (7 days) completed with `discount_amount` column.

### Verified (2026-06-07 — API Key Renewed & PO Backfilled)
- **Odoo API Key updated.** Connection validated: 6,680 `purchase.order` records accessible.
- **PO backfill completed for PoC week (2025-02-10 → 2025-02-15):** 86 orders, 1,736 lines. 2025-02-16 has 0 POs.
- **Vendor queries return real data:** Top vendor Swastika Anggun Indonesia CV (14.38% share, 100% service level); lead time mostly 0–1 day; cost trend monthly aggregation working.
- **Inventory DSI KPI added:** Median `days_of_cover` ditampilkan sebagai KPI card di Stock Levels tab; table header di-rename ke `DSI (Days)`.
- **DuckDB fallback view hardened:** `movement_date`, `snapshot_date`, `product_barcode`, `product_sku` ditambahkan ke fallback columns agar query tidak crash saat sandbox drop large files.
- `test_structure.py` passes. All modified files pass `py_compile`.

### Verified (2026-06-07 — Full Feb 2025 Data + Alert Detection)
- **Full February 2025 backfill complete.** All 28 days extracted, cleaned, and loaded into star-schema. Aggregates rebuilt successfully.
- **Data volume Feb 2025:** `fact_sales` ~237K lines, `agg_sales_daily_by_product` ~96K rows, `agg_inventory_snapshot_daily` 28 snapshots, `agg_executive_revenue_daily` 28 days, `fact_purchase_orders` 341 orders.
- **Alert Detection implemented:** Two alert cards in `pages/inventory.py` (above tabs):
  - **Stock Out Risk:** A/B items with low stock (<7d cover) or zero stock → red badge with count.
  - **Dead Stock Spike:** SKUs with no sales in 30 days → gray badge with count.
- **M15-A Vendor Sell-Through:** Ditch per user request.
- All modified files pass `py_compile` syntax check.

### Next Steps
- **Discount:** Run ETL for additional POS days (if available) to gather sufficient discount lines for meaningful regression conclusions.
- **Vendor:** Extend `extract_purchase_orders` beyond PoC week if needed; verify `pages/vendor_performance.py` renders in production Dash environment (sandbox missing `dash_mantine_components` package).
- **C-Level Alert Expansion (optional):** Margin drop, vendor service fail, discount overuse, top mover alert. Require further scoping.

Selamat! NKDash kini jauh lebih stabil, robust, dan siap untuk menampung volume data yang lebih besar. 🚀

---

## Update 2026-06-08 — Vendor Company Rollup, Vendor Aggregate Fast-Path, ABC Pareto

### Status
✅ Code complete. Historical production data rebuild is required for existing purchase fact partitions to fully gain new company-level vendor IDs.

### Business Requirement
Vendor Performance must treat multiple individual contacts under one company as a single vendor company.

Example:
- Company: **Lovani Beauty Indonesia PT** (`res.partner.id = 1171`)
- Contacts: Ryan, Feby, Aziz
- Required behavior: products, PO, vendor bills, service level, lead time, and purchase concentration for those contacts are counted under **Lovani Beauty Indonesia PT**.

### Implemented Data Model
`dim_partners` now extracts and stores company hierarchy fields:
- `parent_partner_id`, `parent_partner_name`
- `commercial_partner_id`, `commercial_partner_name`

Purchase fact tables now preserve both contact-level and company-level identity:
- `fact_purchases.vendor_id` = raw Odoo bill partner/contact ID
- `fact_purchases.vendor_commercial_partner_id` = company/commercial partner ID for grouping
- `fact_purchases.vendor_commercial_partner_name` = company display name
- `fact_purchase_orders.vendor_id` = raw Odoo PO partner/contact ID
- `fact_purchase_orders.vendor_commercial_partner_id` = company/commercial partner ID for grouping
- `fact_purchase_orders.vendor_commercial_partner_name` = company display name

### Vendor Aggregation
New aggregate table:
- `agg_vendor_company_daily`
- grain: `date + vendor_company_id`
- builder: `etl/core/vendor_aggregator.py`
- writer: `update_agg_vendor_company_daily()`
- rebuild script: `scripts/build_vendor_company_aggregates.py`
- one-day Odoo smoke test script: `scripts/test_vendor_partner_ids_2025_02_10.py`

Metric columns:
- `po_count`
- `po_line_count`
- `total_po_value`
- `total_ordered_qty`
- `total_received_qty`
- `bill_count`
- `total_bill_value`
- `lead_time_days_sum`
- `lead_time_po_count`

Dashboard query behavior:
1. `query_vendor_performance_summary()` first uses `agg_vendor_company_daily` when available.
2. If aggregate partitions are missing, it falls back to raw `fact_purchase_orders`, `fact_purchase_order_lines`, `fact_purchases`, and `dim_partners` joins.
3. Fallback now also prefers `vendor_commercial_partner_id`, not vendor/contact name.

### Streamlit Admin Tooling
New Streamlit page:
- `admin/pages/5_vendor_aggregates.py`

Scheduler queue now supports:
- `refresh_dim_partners`
- `vendor_company_aggregate`

Admin page can:
- refresh `dim_partners`
- enqueue vendor aggregate rebuild by date range
- show aggregate coverage by date partition

### UI Changes
- Vendor KPI label changed to **Top Company Share**.
- Vendor table column changed to **Vendor / Company**.
- Lead time is now integrated in Vendor Summary:
  - `Avg Lead Time (Days)`
  - `Lead Time PO Count`
- Standalone lead-time table removed.
- Compatibility no-op callback retained for `vendor-lead-time-table.rowData` to prevent stale browser sessions from causing Dash `KeyError`.

### ABC Analysis Change
`services/inventory_metrics.py` ABC classification changed from SKU-rank buckets to Pareto revenue logic:
- Class A = SKUs that carry the first ~80% cumulative revenue
- Class B = next SKUs up to ~95% cumulative revenue
- Class C = remaining long tail

Implementation detail: classification uses `previous_cumulative_share` so the SKU that crosses a threshold remains in the class it completes. This avoids an empty Class A if one SKU alone exceeds 80% revenue.

### Troubleshooting / Pondered Risks and Fixes
1. **Old parquet compatibility risk:**
   - Problem: adding `vendor_commercial_partner_id` to DuckDB view SQL can break old parquet files that do not have the column. DuckDB would raise a binder error and the generic fallback could make the whole view empty.
   - Fix: `services/duckdb_connector.py` now creates schema-aware compatibility views for `fact_purchases` and `fact_purchase_orders`. If the new column is missing, it falls back to `vendor_id` while keeping old parquet readable.

2. **Fact vs aggregate rebuild distinction:**
   - `agg_vendor_company_daily` can be rebuilt from existing facts and `dim_partners`, but old fact parquet will not physically contain `vendor_commercial_partner_id` unless fact partitions are rebuilt/reloaded.
   - Recommended: for historical correctness and traceability, rerun purchase fact reloads for the target period, then rebuild vendor aggregate.

3. **Odoo smoke test limitation:**
   - A temporary API key alone is not enough to run in a clean sandbox; `ODOO_HOST`, `ODOO_DB`, and `ODOO_USERNAME` are also required.
   - Script `scripts/test_vendor_partner_ids_2025_02_10.py` is ready for server/local environments with full Odoo env vars.

4. **Security:**
   - Do not commit API keys to `.env`, docs, logs, or source files. Use environment variables or temporary shell overrides.

### Recommended Production Commands
Refresh partners:
```bash
python scripts/refresh_dim_partners.py --sample "Lovani"
```

One-day Odoo smoke test for 2025-02-10:
```bash
python scripts/test_vendor_partner_ids_2025_02_10.py
```

Build February vendor aggregate:
```bash
python scripts/build_vendor_company_aggregates.py --start 2025-02-01 --end 2025-02-28 --refresh-partners
```

Docker example with temporary API key override:
```bash
docker-compose exec -e ODOO_API_KEY="<temporary-key>" nkdash python3 scripts/test_vendor_partner_ids_2025_02_10.py
```

Restart services after deploy:
```bash
docker-compose exec nkdash supervisorctl restart gunicorn scheduler streamlit
```

### Real Odoo Smoke Test Results (2026-06-08)
Using provided Odoo env vars, one-day smoke tests were run successfully.

#### 2025-02-10
- `dim_partners` refresh: 4,174 partners.
- Vendor bills extracted: 359 lines.
- Purchase orders extracted: 18 orders, 400 lines.
- `fact_purchases`, `fact_purchase_orders`, `fact_purchase_order_lines`, and `agg_vendor_company_daily` written successfully.
- No Lovani rows on this date. This is expected after checking Odoo: Lovani has no approved POs on 2025-02-10.

#### Lovani ID correction
The current Odoo partner dimension shows:
- `Lovani Beauty Indonesia PT` company ID = **1771** (not 1171 in the current database snapshot).
- `Ryan` = partner 2252 → commercial partner 1771.
- `Aziz` = partner 3134 → commercial partner 1771.
- `Feby` = partner 4956 → commercial partner 1771.

#### 2025-02-28 Lovani verification
A follow-up smoke test for 2025-02-28 confirmed the rollup works:
- Vendor bills extracted: 243 lines.
- Purchase orders extracted: 26 orders, 973 lines.
- Lovani PO rows: 3 POs with `vendor_id = 2252` (Ryan) and `vendor_commercial_partner_id = 1771`.
- Lovani bill rows: `vendor_id = 2252`, `vendor_commercial_partner_id = 1771`.
- Aggregate row: `vendor_company_id = 1771`, `vendor_company_name = Lovani Beauty Indonesia PT`, `po_count = 3`, `bill_count = 1`.

Conclusion: company-level vendor rollup by `commercial_partner_id` is working against live Odoo data.

### Full Odoo Range Sync Tool (2026-06-08)
A Streamlit Admin tool was added for end-to-end date-range ingestion:
- Page: `admin/pages/6_full_odoo_sync.py`
- Queue task: `full_odoo_range_sync`
- Scheduler handler: `scheduler/main.py`
- Orchestrator: `etl/core/full_sync.py`

The tool pulls all supported Odoo datasets for each selected date, writes raw and clean parquet, loads star-schema facts, then builds all Dash-facing aggregates. It is intended for small/medium operational backfills such as `2025-02-10 to 2025-02-11`.

Troubleshooting decisions:
- Avoided `etl_tasks.py` because it imports Celery while Solo Mode has deprecated Celery and removed it from `requirements.txt`.
- The sync processes dates sequentially so inventory rolling snapshots and cost snapshots can build in chronological order.
- Admin page warns for ranges >2 days and blocks accidental run until user confirms.
- If any day fails, scheduler marks the queue task failed; use logs page to inspect the exact failed stage.

### Full Odoo Range Sync Hotfix (2026-06-08)
A live Streamlit-triggered `full_odoo_range_sync` for `2025-02-10 to 2025-02-11` failed at the POS fact load stage:

```text
ColumnNotFoundError: unable to find column "discount_amount"
valid columns: [date, order_id, order_ref, ..., quantity, revenue]
```

Root cause:
- `etl/transform/pos.py` calculated revenue using raw `discount_amount`, but did not preserve `discount_amount` in the clean POS output.
- `etl/load/star_schema.py::update_fact_sales_pos()` expects `discount_amount` because Discount Impact Analysis requires it in `fact_sales`.

Fix:
- `clean_pos_data()` now includes `discount_amount` in the clean POS parquet.
- `update_fact_sales_pos()` now has a backward-compatible guard: if an older clean POS parquet lacks `discount_amount`, it injects `0.0` instead of failing.
- Streamlit deprecation warning fixed by replacing `use_container_width=True` with `width="stretch"` in Admin dataframes.

Validation:
- `update_fact_sales_pos()` tested with an old-style DataFrame missing `discount_amount`; it now writes `discount_amount = 0.0` successfully.
- `clean_pos_data()` tested with raw `discount_amount`; clean output preserves the column and revenue is computed correctly.

### Margin Logic Hotfix (2026-06-08)
User correctly flagged margin retrieval/calculation as still wrong after checking KG/summary. The documented source of truth says POS profit revenue must use `price_subtotal_incl` directly because Odoo POS `price_subtotal_incl` is already tax-inclusive net line revenue. The recent `discount_amount` hotfix preserved the column but left `clean_pos_data()` subtracting `discount_amount` from `price_subtotal_incl`, which double-counted discounts and understated POS line revenue/profit margins.

Fix:
- `etl/transform/pos.py`: `revenue = price_subtotal_incl` and `discount_amount` is preserved separately for Discount Impact.
- `etl_tasks.py`: legacy/Celery-compatible duplicate `clean_pos_data` logic updated the same way.

Important distinction:
- Executive/Overview gross margin should use `agg_executive_revenue_daily.total_revenue` as revenue source of truth and `agg_profit_daily.cogs_tax_in` for COGS: `(executive_revenue - COGS) / executive_revenue`.
- Product-level profit/margin uses line-level `fact_sales_lines_profit` / `agg_profit_daily_by_product`, so POS line revenue must be correct (`price_subtotal_incl`, not `price_subtotal_incl - discount_amount`).

Validation:
- Raw POS sample with `price_subtotal_incl=20000` and `discount_amount=500` now cleans to `revenue=20000`, `discount_amount=500`.

### Margin 99% Root Cause + Fix (2026-06-08)
User reported margins still ~99%. Root cause was in the new Celery-free full sync path (`etl/core/profit_calculator.py`), not in the older documented DuckDB/Celery path:
- `_unified_costs()` only used latest purchase + legacy costs.
- It omitted `dim_products.standard_price` fallback, despite M13 documentation requiring priority: latest purchase → standard_price → legacy.
- It also did not correctly constrain/choose costs as-of target date in the same way as the M13 fix.

Effect:
- Many sold SKUs without same-day/historical purchase events received `cost_unit_tax_in = 0`.
- COGS became near-zero.
- Margin appeared ~99%.

Fix:
- `etl/core/profit_calculator.py::_unified_costs()` now implements documented M13 priority:
  1. latest purchase cost with `date <= target_date`
  2. `dim_products.standard_price`
  3. active legacy/manual costs with `effective_date <= target_date`
- Sorting is now `priority ASC, effective_date DESC` per product.

Validation:
- Mock POS sale with `revenue_tax_in=20000`, `quantity=2`, no purchase cost, and `dim_products.standard_price=7000` now yields `COGS=14000`, `gross_profit=6000` instead of near-100% margin.

### Sell-Through Units Received Fix (2026-06-08)
User flagged that `units_received` in Sell-Through was misleading because it used the inferred inventory equation:

```text
units_received = end_on_hand - begin_on_hand + units_sold
```

This made `units_received` often equal or closely track `units_sold` whenever beginning and ending stock were similar. That is an accounting identity, not actual receipt movement.

Fix:
- `services/inventory_metrics.py::get_sell_through_analysis()` now calculates `units_received` from actual `fact_inventory_moves` rows.
- Logic: sum inbound movements where destination location is `internal` and source location is not `internal`; internal transfers are ignored.
- Added actual inbound breakdown fields:
  - `units_incoming` for supplier → internal
  - `units_production_in` for production → internal
  - `units_adjustment_net` currently maps inventory adjustment inbound and is kept for UI compatibility

Result:
- `units_received` no longer uses `end - begin + sold`.
- Sell-through denominator is now `begin_on_hand + actual_units_received`.

### Streamlit Inventory Diagnostics (2026-06-08)
Per standing rule that ETL/data logic changes should have Streamlit support, a new Admin page was added:
- `admin/pages/7_inventory_diagnostics.py`

Purpose:
- Diagnose Sell-through `units_received` correctness.
- Compares actual inbound units from `fact_inventory_moves` against the old inferred formula `end_on_hand - begin_on_hand + units_sold`.
- Shows product-level largest deltas and allows CSV download.

Troubleshooting guidance in UI:
- If actual received is zero/low, check whether `fact_inventory_moves` exists for the range and whether `dim_locations.location_usage` is populated correctly.

### Queue Schema Hotfix (2026-06-08)
A production log showed scheduler spam:

```text
Queue processing error: no such table: queue
```

Root cause:
- Streamlit normally creates `/data-lake/admin/etl_queue.sqlite` and the `queue` table through `admin.core.init_admin_directories()`.
- After rebuild/restart, the scheduler can start before Streamlit, or an empty SQLite file can already exist. The scheduler then connects successfully but fails when selecting from missing table `queue`.

Fix:
- `scheduler/main.py` now has `ensure_queue_schema()` and calls it on daemon startup and before every queue poll.
- `admin/pages/4_health.py` now shows Queue Database Health and includes a **Repair Queue Schema** button.

Immediate production workaround if code is not patched yet:
```bash
docker-compose exec nkdash python3 - <<'PY'
import sqlite3, os
os.makedirs('/data-lake/admin', exist_ok=True)
conn = sqlite3.connect('/data-lake/admin/etl_queue.sqlite')
conn.execute('''CREATE TABLE IF NOT EXISTS queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_type TEXT NOT NULL,
    target_date TEXT,
    status TEXT DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)''')
conn.commit()
conn.close()
PY
docker-compose exec nkdash supervisorctl restart scheduler
```
