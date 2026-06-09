# NKDash Reconciliation Plan (2026-06-09)

**Scope:** 4 to-ponder / troubleshoot items raised for the inventory & cost logic.
**Status:** ✅ EXECUTED (R1, 2026-06-09). All four items implemented per the decisions below; tests
in `tests/test_reconciliation_2026_06_09.py` pass (5/5). See SSOT §12 changelog v5.1.

**Decisions applied:**
1. ABC — add **tooltip only** (no formula change; current method confirmed correct).
2. Days of Cover/DSI/Days Left — **rename labels only** to "Days of Sales" (internal field kept);
   mismatch documented in SSOT §3 + knowledge graph.
3. Sell-through `units_received` — **supplier + production**, excluding adjustments.
4. `dim_products.standard_price` — extract in modular `etl/extract/dimensions.py` (covers scheduler
   **and** the Streamlit Full Odoo Range Sync, since full_sync calls the same extractor).

Original plan (findings, verdicts, file maps) retained below for reference.

> Cross-checked against the cloned `main`. Line numbers are indicative (current `main`).

---

## Item 1 — ABC analysis formula (is "sort by revenue + threshold" correct?)

### Current code
`services/inventory_metrics.py`:
- `DEFAULT_ABC_THRESHOLDS = {"a": 0.8, "b": 0.95}` (cumulative-share thresholds).
- `_query_abc_products()` aggregates **`SUM(revenue)`** and `SUM(quantity)` per product from
  `agg_sales_daily_by_product` for the selected period, ordered by `revenue DESC`.
- `get_abc_analysis()` sorts by revenue desc → cumulative revenue → cumulative share →
  classifies via `previous_cumulative_share` (A < 0.80, B < 0.95, else C).

### Verdict: **Methodology is essentially CORRECT, with one terminology/》value-basis caveat.**
The standard ABC method is:
1. Compute **Annual Consumption Value (ACV) = annual demand × unit cost** per SKU.
2. Sort descending, compute **cumulative % of total value**.
3. Assign **A ≈ first 70–80%**, **B ≈ next 15–25% (to ~95%)**, **C = remainder (~5%)**.
This is confirmed by multiple inventory-management references (annual consumption value, descending
sort, cumulative-% thresholds, 80/95 cutoffs). Sources:
- ISM — "assigning A to the top 70%–80%, B to the next 15%–25%, C to the rest." [1](https://www.ism.ws/logistics/inventory-management-analysis/)
- Mobile Inventory — "threshold bands — typically 80 percent and 95 percent cumulative value." [2](https://blog.mobileinventory.net/abc-inventory-analysis-explained-with-examples/)
- LeanDNA — "A = 80% of value, B = next 15%, C = 5%." [4](https://leandna.com/resource/helping-your-buyers-understand-the-abcs-of-abc-analysis)

So the current **cumulative-threshold (80/95) approach is the right model** — the earlier worry
that it might be wrong is unfounded. The previous "top-20%/50% SKU-count bucket" method (replaced in
M16-B) was the less-correct one; the current code already moved to the correct cumulative model.

**The one nuance worth fixing:** the canonical value basis is **consumption value = quantity ×
unit cost (or revenue)**. The code uses **`revenue`** (net sales value), which is an accepted and
common basis (value-based ABC by sales value). That's fine and defensible. Two optional refinements:
1. **Make the value basis explicit & selectable** — keep `revenue` as default, but document it as
   "value-based ABC by period sales value." (Most retail BI tools use sales value; this matches.)
2. **Period vs annualization** — ABC is meant to run on a **stable window (6–12 months / rolling
   12-mo)**; the UI lets the user pick any date range, so a 1-week window can produce noisy classes.
   Recommendation: default the ABC date range to a longer window (e.g. last 90–365 days) and add a
   helper note in the UI that short windows are noisy. Sources recommend 6–12 months of data. [1](https://www.ism.ws/logistics/inventory-management-analysis/) [2](https://blog.mobileinventory.net/abc-inventory-analysis-explained-with-examples/)

### Proposed change (LOW risk, mostly docs + small UX)
- **No formula rewrite needed.** Keep cumulative-revenue 80/95 thresholds.
- (Optional) Default ABC date range to a longer lookback; add UI caption "Value-based ABC by sales
  value; use ≥90 days for stable classes."
- Update SSOT §6 business rules to state the value basis explicitly and cite the standard.

### Files
- `pages/inventory.py` (optional: default date range + caption) — no logic change to classification.
- `SSOT.md` (§6 ABC rule wording).

### Validation
- `tests/test_inventory_page_thorough.py` (ABC section) should still pass unchanged.
- Add 1 unit test asserting the canonical example (10 SKUs, A≤80%, B≤95%, C rest) classifies correctly.

---

## Item 2 — Inventory "Days of Cover" → rename to "Days of Sales"; ignore inventory adjustments

### Current code
- Metric column is `days_of_cover = on_hand_qty / avg_daily_sold` (computed in two places:
  `inventory_metrics.py` ~L287 and ~L756). `avg_daily_sold = units_sold / lookback_days`.
- **UI labels are inconsistent:** `pages/inventory.py` shows it as `"DSI (Days)"` (L273),
  `"Days Left"` (L427), and `"Days of Cover"` (L480, L547); KPI card titled `"Median DSI"` /
  `"Median DSI (Days of Sales Inventory)"` (L792, comment L1515).
- Adjustments: `days_of_cover` itself doesn't touch adjustments (it's stock ÷ sales rate), but the
  **demand input** (`units_sold` from `agg_sales_daily_by_product`) is pure POS/invoice sales — good.
  Where adjustments matter is the **on-hand / received** side (see Item 3).

### Verdict: **Rename-only for the metric label, plus enforce "ignore adjustments" consistently.**
"Days of Cover", "DSI", "Days Left" all refer to the same quantity. User wants a single name:
**"Days of Sales"** everywhere (column headers, KPI cards, chart titles, tooltips, CSV export header).

The underlying field name `days_of_cover` can stay internally (to avoid breaking callbacks/keys), OR
be renamed to `days_of_sales` end-to-end. **Recommended: rename the user-facing labels only** and add
an alias; full field rename is higher-risk (touches AgGrid `field`, dict keys, CSV columns, tests).

### Proposed change
1. Replace all **display strings** with **"Days of Sales"**:
   - `pages/inventory.py` headers L273 (`DSI (Days)`), L427 (`Days Left`), L480/L547 (`Days of Cover`).
   - KPI card `"Median DSI"` → `"Median Days of Sales"` (L792); chart titles L804–805 / L882.
   - Any tooltip/help text mentioning "cover"/"DSI".
2. **Confirm adjustments are excluded from the sales demand rate** — they already are (sales come
   from `agg_sales_daily_by_product`, not from inventory moves). Add a guard/test to keep it that way.
3. (Decision needed) Keep internal field `days_of_cover` vs rename to `days_of_sales`. Default plan:
   **keep field name, change labels** (lower risk). If you want the field renamed too, say so.

### Files
- `pages/inventory.py` (labels, KPI titles, chart titles, CSV header).
- `services/inventory_charts.py` (chart axis/title text if any "cover"/"DSI").
- `SSOT.md` (§6/§9 terminology).
- Tests referencing the labels, if any.

### Validation
- `pytest tests/test_inventory_page_thorough.py tests/test_chart_structures.py` green.
- Manual: Stock Levels tab shows "Days of Sales" consistently; KPI card "Median Days of Sales".

---

## Item 3 — Sell-through reconcile: "received always equals sold" (formula bug, schema change)

### Current code (already partially fixed, but with a real remaining defect)
`get_sell_through_analysis()` in `services/inventory_metrics.py` (L351–540):
- **Good news:** it already computes `units_received` from **`fact_inventory_moves`** with the
  **destination as the anchor** (`dest.location_usage = 'internal'` AND `src.location_usage <>
  'internal'`) — i.e. it no longer uses the inferred `end − begin + sold` identity. The KG note that
  warned "received ≈ sold" describes the *old* formula; current code moved off it.
- **Remaining defect (matches your request):** the `units_received` **total** is
  `SUM(ABS(qty_moved))` over **all** non-internal sources, which **includes inventory adjustments**
  (source `usage = 'inventory'`, broken out as `units_adjustment_in`). You explicitly want
  **adjustments ignored**. So today: `units_received = supplier_incoming + production_in +
  adjustment_in`, and the sell-through denominator `begin + units_received` is inflated by adjustments.
- The schema already carries what we need: `fact_inventory_moves` has `location_src_id`,
  `location_dest_id`, `location_dest_usage`, `qty_moved`, `movement_type` (incl. `'adjustment'`),
  and `inventory_adjustment_flag` (set in `etl/extract/inventory_moves.py`). **No new extraction
  needed** — the "received from inventory moves with destination as anchor" design is already in place.

### Verdict: **Not a "received == sold" identity bug anymore; the real fix is to EXCLUDE adjustments
from `units_received` and make the receipt definition crisp.** Minimal schema work required.

### Proposed change
1. **Redefine `units_received` = real procurement/production inbound only**, excluding adjustments:
   - `units_received = supplier_incoming (+ production_in if desired)`.
   - Exclude rows where `src.location_usage = 'inventory'` OR `inventory_adjustment_flag = TRUE` OR
     `movement_type = 'adjustment'`.
   - Keep `units_adjustment_in` as a **separate diagnostic column** (not added into received).
2. Update the denominator: `sell_through = units_sold / (begin_on_hand + units_received)` with the new
   adjustment-free `units_received`.
3. **Propagate everywhere that reads it (incl. Streamlit):**
   - `services/inventory_metrics.py` — query + result columns + category rollup (L401–540).
   - `services/inventory_charts.py` — sell-through charts.
   - `pages/inventory.py` — "Units Received" column (L318), KPI "Units Received" (L840), CSV export,
     normalization (L1032).
   - `admin/pages/7_inventory_diagnostics.py` — already compares actual vs inferred; update it to also
     show "received excl. adjustments" vs "received incl. adjustments" so the diagnostic stays truthful.
4. **Schema:** no parquet schema change strictly required (columns exist). If you want an explicit
   persisted `units_received_excl_adjustment`, that's a metrics-layer column, not a fact-table column.
   → **Recommendation: compute in the metrics layer; no fact re-extraction/backfill needed.**

### Files
- `services/inventory_metrics.py`, `services/inventory_charts.py`, `pages/inventory.py`,
  `admin/pages/7_inventory_diagnostics.py`, `SSOT.md` (§6 sell-through rule).

### Validation
- New/updated unit test: a fixture with supplier-in, production-in, and an adjustment-in for the same
  product → assert `units_received` excludes the adjustment and `sell_through` denominator matches.
- `tests/test_inventory_parity.py` + `test_inventory_page_thorough.py` green.
- Manual: Sell-through tab "Units Received" no longer mirrors "Units Sold" when only adjustments move.

---

## Item 4 — Cost fallback from `dim_products.standard_price` (ensure it is actually extracted)

### Current code — **CONFIRMED BUG**
- The **fallback consumers are correct**: `etl/core/profit_calculator.py::_unified_costs()` uses
  `dim_products.standard_price` as priority-2 fallback; the DuckDB `dim_products` table declares a
  `standard_price DOUBLE` column; legacy `etl_tasks.py` (L2198/L2225) extracts `standard_price`.
- **BUT the live modular extractor does NOT pull it.** `etl/extract/dimensions.py` (L57) requests
  only:
  ```python
  ['id', 'name', 'categ_id', 'x_studio_brand_id', 'barcode', 'default_code']
  ```
  and the row dict (L77–83) has **no `standard_price`**. Since Solo Mode / `full_sync.py` /
  `scheduler` use `etl/extract/dimensions.py` (NOT `etl_tasks.py`), a freshly built
  `dim_products.parquet` will **lack `standard_price`** → fallback resolves to 0 → COGS≈0 →
  **margins regress to ~100%** (the exact M13/M16 bug, re-introduced via the modular path).

### Verdict: **Real, high-impact bug. Fix the modular dimension extractor to pull `standard_price`.**

### Proposed change
1. `etl/extract/dimensions.py`:
   - Add `'standard_price'` to the `product.product` field list (L57).
   - Add `'standard_price': float(prod.get('standard_price') or 0.0)` to the product row dict (L77–83),
     mirroring legacy `etl_tasks.py` L2225.
2. **Defensive fallbacks already exist** (`profit_calculator` injects `standard_price=0.0` if column
   missing; DuckDB declares the column) — keep them, but now the column will be populated.
3. **Data action (not code):** rebuild `dim_products` from Odoo so the column is actually filled, then
   rebuild profit aggregates for the affected range:
   ```bash
   # via scheduler queue: refresh_dimensions  (then) profit rebuild for the range
   python scripts/rebuild_profit_with_standard_price.py   # or full_odoo_range_sync small range
   ```
4. Add a **data-quality assertion**: a quick check / test that `dim_products` has `standard_price` and
   that a meaningful % of sold SKUs have `standard_price > 0` (M13 reported 55,830/75,869).

### Files
- `etl/extract/dimensions.py` (the actual fix).
- (verify) `etl/core/schema.py` / any `DIM_PRODUCTS` schema constant includes `standard_price`.
- `SSOT.md` (§6 cost priority note: clarify the *modular* extractor now pulls `standard_price`).
- New test: `tests/test_profit_etl.py` or a small `test_dim_products_standard_price.py`.

### Validation
- Unit: mock extractor output includes `standard_price`; `_unified_costs` picks standard_price when no
  purchase cost; mock sale (rev 20000, qty 2, standard_price 7000) → COGS 14000, margin ≠ ~100%.
- Integration (server, needs Odoo env): refresh dims → confirm `dim_products.standard_price` populated
  → rebuild profit for 2025-02-10 → Overview margin ≈ 12.4% (matches M13 verification).

---

## Suggested execution order (lowest risk → highest impact)
1. **Item 4** (extractor one-liner + data rebuild) — fixes the margin regression; highest impact.
2. **Item 3** (exclude adjustments from `units_received`) — metrics-layer + UI + Streamlit; medium.
3. **Item 2** (label rename "Days of Sales") — mostly strings; low risk.
4. **Item 1** (ABC) — confirm correct; doc + optional UX default; lowest code change.

## Open decisions for you
- **Item 2:** rename only the labels, or also rename the internal field `days_of_cover → days_of_sales`
  (and all dict keys / AgGrid `field` / CSV headers / tests)?
- **Item 3:** should `units_received` include **production_in**, or **only supplier incoming**?
  (Plan default: supplier + production, excluding adjustments. Tell me if production should be excluded too.)
- **Item 1:** keep value basis = `revenue` (sales value), or switch to `quantity × unit_cost`
  (true consumption value)? And do you want the ABC date range defaulted to a longer window?
- **Item 4:** after the code fix, do you want me to also queue the data rebuild steps (needs Odoo env),
  or just land the code + tests?

---

## R2 (2026-06-09) — Daily scheduled pipeline completeness

**Finding:** `scheduler/main.py::run_full_daily_pipeline` (the automated daily run) built only
POS / sales invoices / inventory moves / stock quants / profit / sales aggregates. It **omitted**:
- Executive revenue: `fact_pos_orders`, `fact_sale_orders`, `agg_executive_revenue_daily`
- Vendor: `fact_purchases`, `fact_purchase_orders` / `_lines`, `agg_vendor_company_daily`
- Inventory aggregates: `agg_inventory_daily`, `agg_inventory_snapshot_daily` (Super-Inventory fast-path)

Those only refreshed through the **manual** Streamlit "Full Odoo Range Sync"
(`etl/core/full_sync.py`), so the Executive Overview, Vendor Performance page, and the
Super-Inventory fast-path went **stale between manual syncs**.

**Fix (delegate to full_sync — DRY):**
- `run_full_daily_pipeline(target_date)` → `etl.core.full_sync.sync_one_day(target_date, refresh_dimensions=True)`
- `run_backfill_pipeline(start, end)` → `etl.core.full_sync.run_full_range_sync(start, end, refresh_dimensions_first=True)`
- Removed the duplicated inline implementation + now-unused imports.

**Result:** the scheduled daily/backfill runs now materialize the exact same complete dataset +
aggregate set as the Streamlit full sync. Single source of truth; the two paths can no longer diverge.

**Tests:** `tests/test_reconciliation_2026_06_09.py` adds delegation + coverage guards (suite 9/9 pass).

**Status:** ✅ EXECUTED (R2, 2026-06-09).

---

## R3 (2026-06-09) — Remove dead Celery code + cosmetic drift

**Finding:** `etl_tasks.py` hard-imports `celery` at module top (line 13); Celery isn't installed
(commented out in `requirements.txt`), so the file — and every `scripts/*` importing it — was already
unimportable/dead. The runtime (gunicorn / streamlit / scheduler, per `supervisord.conf`) never
touches it. `etl/pipelines/{daily,ranges,health}.py` were imported only by `etl_tasks.py`.

**Removed:**
- `etl_tasks.py`, `etl/pipelines/` (daily, ranges, health, __init__) — Celery core.
- `etl_runner.py`, `detl_runner.py` (Tkinter GUIs over `docker-compose exec`), `manage-etl.bat`.
- 21 `scripts/*` that imported `etl_tasks` (backfill_*, build_aggregates_week, build_profit_week,
  extract_*_week, rebuild_feb_aggregates, regenerate_inventory_star*, regenerate_*, test_regen_day,
  test_write, backfill_*).
- `tests/test_profit_etl.py` (imported legacy private `_build_*`).

**Kept & migrated:**
- `scripts/build_vendor_company_aggregates.py` → modular `etl.core.vendor_aggregator` +
  `etl.load.star_schema.update_agg_vendor_company_daily` (was `etl_tasks.update_vendor_company_aggregate.run`).
- 13 modular `scripts/*` (rebuild_profit_with_standard_price, refresh_dim_partners, test_*_views, etc.).

**Cosmetic drift fixed:**
- `etl/__init__.py` docstring no longer claims "public API remains in etl_tasks.py".
- `tests/test_overview_page_thorough.py` docstring: Executive Overview is `pages/home.py`
  (there is no `pages/executive.py`).
- Parity test comment clarified (frozen baseline; etl_tasks removed).

**Verification:** runtime entrypoints (`app.py`, `scheduler/main.py`, `admin/app.py`,
`etl/core/full_sync.py`, `etl/tasks.py`) contain zero Celery/etl_tasks references; Dockerfile/compose
already Celery-free. Recon test suite still green.

**Status:** ✅ EXECUTED (R3, 2026-06-09).
