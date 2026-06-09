# M15: Vendor Sell-Through & C-Level Alert Detection (Plan)

**Date:** 2026-06-07
**Scope:** M15 — Vendor Sell-Through + C-Level Anomaly Alerts
**Owner:** Agent
**Status:** PLANNED

---

## 1. Vendor Sell-Through (M15-A)

**Goal:** Measure kecepatan dari PO confirmation (`date_approve`) sampai produk pertama kali terjual (`fact_sales` line pertama per SKU).  
**Metric:** `AVG(first_sale_date - po_approve_date)` dalam hari, per vendor / per SKU.

**Data Source:**
- `fact_purchase_orders` (PO header, `date_approve`, `vendor_id`)
- `fact_purchase_order_lines` (PO line, `product_id`)
- `fact_sales` (POS lines, `date`, `product_id`)

**Implementation:**
1. **New DuckDB Query:** `query_vendor_sell_through(start_date, end_date)`
   - CTE: `first_po_per_product` — `MIN(po.date)` per `product_id` & `vendor_id`.
   - CTE: `first_sale_per_product` — `MIN(fact_sales.date)` per `product_id` setelah PO date.
   - Join: `AVG(DATE_DIFF('day', po.date, first_sale.date))` per vendor.
   - Filter: hanya PO dalam periode, hanya SKU yang punya penjualan (exclude dead stock dari sell-through calculation).

2. **New Metric Service:** `get_vendor_sell_through(start_date, end_date, limit=20)` di `services/vendor_metrics.py`.

3. **UI Update:** `pages/vendor_performance.py`
   - KPI Card ke-4: "Avg Sell-Through (days)".
   - Table baru: "Sell-Through by Vendor" (`vendor_name`, `avg_sell_through_days`, `sku_count`, `fastest_sku`, `slowest_sku`).

**Acceptance Criteria:**
- Query < 500ms untuk PoC week (1,736 PO lines × 74K sales lines).
- Hasil realistis: FMCG biasanya 0–7 hari (sama-day / next-day bill posting).

---

## 2. C-Level Alert / Anomaly Detection (M15-B)

**Goal:** Auto-flag kondisi bisnis yang butuh perhatian eksekutif, tanpa harus buka tab manual. Dashboard menampilkan "traffic light" cards.

**Alert Types:**

| Alert | Trigger | Location | Color |
|-------|---------|----------|-------|
| **Margin Drop** | Gross margin < 5% atau turun > 5 poin vs periode sebelumnya | Executive / Home | Red |
| **Vendor Service Fail** | Vendor dengan service level < 80% atau lead time > 7 hari | Vendor Performance | Red |
| **Stock Out Risk** | Class A/B items dengan DSI < 7 hari | Inventory | Orange |
| **Dead Stock Spike** | Jumlah dead stock SKU naik > 10% vs minggu lalu | Inventory | Orange |
| **Discount Overuse** | Discount ratio > 5% revenue atau diskon tidak meningkatkan uplift | Sales | Yellow |
| **Top Mover Alert** | Top 10 SKU revenue share turun > 20% vs periode sebelumnya | Home | Yellow |

**Implementation:**
1. **New Module:** `services/anomaly_detection.py`
   - `query_alerts_summary(as_of_date)` — return `List[Alert]` dengan fields: `alert_type`, `severity`, `message`, `metric_value`, `threshold`, `affected_count`.
   - `compare_period` helper: current vs previous N days.

2. **New Component:** `components/alert_banner.py`
   - Reusable banner/card component yang bisa dipakai di `pages/home.py` dan `pages/executive.py`.

3. **UI Integration:**
   - `pages/home.py`: Tambah "Alerts" section di atas overview, dengan card horizontal (red/orange/yellow badges). Klik → drill-down ke page terkait.
   - `pages/executive.py`: Alert summary di sebelah revenue cards.
   - `pages/vendor_performance.py`: Alert card untuk vendor underperform.

**Acceptance Criteria:**
- Alert computation < 1s (semua query dari pre-aggregated tables).
- UI render < 2s (no heavy JS).
- False positive minimal: threshold diset conservatif (hanya flag beneran abnormal).

---

## 3. Technical Notes

- **No new ETL needed** — semua data sudah ada di star-schema.
- **No new fact tables** — query langsung dari existing views.
- **DuckDB query priority:** gunakan `agg_*` tables, jangan scan `fact_sales` full jika bisa dihindari.
- **Backward compatibility:** existing pages & callbacks tidak boleh berubah signature (tambah Output baru boleh, hapus/hilangkan tidak boleh).

---

## 4. Effort Estimate

| Task | Effort | Risk |
|------|--------|------|
| M15-A: Vendor Sell-Through query + table | 2–3 jam | Low (join PO + sales) |
| M15-A: Vendor page UI update | 1–2 jam | Low |
| M15-B: Anomaly queries (6 alert types) | 3–4 jam | Medium (periode comparison tricky) |
| M15-B: Alert component + UI integration | 2–3 jam | Low |
| **Total** | **8–12 jam** | |

---

## 5. Next Step
Approve plan → implement M15-A (Vendor Sell-Through) dulu → M15-B (Alerts) setelahnya.
