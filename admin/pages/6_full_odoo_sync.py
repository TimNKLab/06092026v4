import streamlit as st
import pandas as pd
import sys
import os
from datetime import date, timedelta
from pathlib import Path

# Ensure import paths resolve
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from admin.theme import apply_cohere_theme
from admin.core import enqueue_task, get_queue_status, format_size
from etl.config import DATA_LAKE_ROOT

st.set_page_config(page_title="Full Odoo Sync", page_icon="🔄", layout="wide")
apply_cohere_theme()

st.title("🔄 Full Odoo Range Sync")
st.markdown(
    """
Use this tool to pull **all dashboard-ready datasets** from Odoo for a date range, then clean and aggregate them.

For example, selecting **2025-02-10 → 2025-02-11** will process each day sequentially:

1. refresh dimensions once
2. pull raw data from Odoo
3. write raw parquet
4. clean data
5. write star-schema facts
6. build all aggregates used by Dash
"""
)

DATASETS = [
    "POS lines → fact_sales",
    "POS order headers → fact_pos_orders",
    "Sale order headers → fact_sale_orders",
    "Customer invoice lines → fact_invoice_sales",
    "Vendor bills → fact_purchases",
    "Purchase orders + lines → fact_purchase_orders / fact_purchase_order_lines",
    "Inventory moves → fact_inventory_moves",
    "Stock quants → fact_stock_on_hand_snapshot",
    "Executive revenue aggregate",
    "Sales aggregates",
    "Profit/COGS aggregates",
    "Inventory daily/snapshot aggregates",
    "Vendor company aggregate",
]

with st.expander("What this sync includes", expanded=False):
    for item in DATASETS:
        st.write(f"- {item}")

st.warning(
    "This job calls Odoo APIs and can take a while. For large ranges, start with 1–2 days first, "
    "then expand after confirming logs are clean."
)

st.subheader("Queue Full Range Sync")

col1, col2 = st.columns([2, 1])
with col1:
    selected_range = st.date_input(
        "Date Range",
        value=(date(2025, 2, 10), date(2025, 2, 11)),
        help="The scheduler will process every date in this range sequentially.",
    )
with col2:
    st.metric("DATA_LAKE_ROOT", str(DATA_LAKE_ROOT))

if isinstance(selected_range, (tuple, list)) and len(selected_range) == 2:
    start_date, end_date = selected_range
else:
    start_date = end_date = selected_range

if start_date > end_date:
    start_date, end_date = end_date, start_date

days = (end_date - start_date).days + 1
target_date_str = f"{start_date} to {end_date}" if start_date != end_date else str(start_date)

m1, m2, m3 = st.columns(3)
with m1:
    st.metric("Start", start_date.isoformat())
with m2:
    st.metric("End", end_date.isoformat())
with m3:
    st.metric("Days", days)

if days > 7:
    st.error(
        "Selected range is more than 7 days. This can be heavy. "
        "Please run smaller batches unless you are intentionally doing a long backfill."
    )
elif days > 2:
    st.warning("Range is more than 2 days. Monitor scheduler logs while it runs.")
else:
    st.success("Range size is suitable for a smoke test / small backfill.")

confirm = st.checkbox(
    "I understand this will pull data from Odoo and rebuild facts/aggregates for the selected range.",
    value=False,
)

if st.button("Enqueue Full Odoo Sync", type="primary", disabled=not confirm):
    try:
        enqueue_task("full_odoo_range_sync", target_date_str)
        st.success(f"Queued `full_odoo_range_sync` for `{target_date_str}`")
    except Exception as e:
        st.error(f"Failed to enqueue full sync: {e}")

st.divider()

st.subheader("Coverage Check")
st.markdown("Shows whether key Dash-ready outputs exist for the selected range.")

KEY_OUTPUTS = [
    ("fact_sales", "star-schema/fact_sales"),
    ("fact_pos_orders", "star-schema/fact_pos_orders"),
    ("fact_sale_orders", "star-schema/fact_sale_orders"),
    ("fact_purchases", "star-schema/fact_purchases"),
    ("fact_purchase_orders", "star-schema/fact_purchase_orders"),
    ("fact_purchase_order_lines", "star-schema/fact_purchase_order_lines"),
    ("fact_inventory_moves", "star-schema/fact_inventory_moves"),
    ("fact_stock_on_hand_snapshot", "star-schema/fact_stock_on_hand_snapshot"),
    ("agg_executive_revenue_daily", "star-schema/agg_executive_revenue_daily"),
    ("agg_sales_daily", "star-schema/agg_sales_daily"),
    ("agg_profit_daily", "star-schema/agg_profit_daily"),
    ("agg_inventory_daily", "star-schema/agg_inventory_daily"),
    ("agg_vendor_company_daily", "star-schema/agg_vendor_company_daily"),
]


def _partition(dataset_rel_path: str, d: date) -> Path:
    return Path(DATA_LAKE_ROOT) / dataset_rel_path / f"year={d.year:04d}" / f"month={d.month:02d}" / f"day={d.day:02d}"


def _has_parquet(path: Path) -> bool:
    return path.exists() and any(path.rglob("*.parquet"))


def _file_count(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(1 for _ in path.rglob("*.parquet"))


def _dir_size(path: Path) -> int:
    if not path.exists():
        return 0
    total = 0
    for f in path.rglob("*"):
        if f.is_file():
            try:
                total += f.stat().st_size
            except Exception:
                pass
    return total

rows = []
current = start_date
while current <= end_date:
    for label, rel_path in KEY_OUTPUTS:
        p = _partition(rel_path, current)
        rows.append({
            "date": current.isoformat(),
            "dataset": label,
            "status": "✅ built" if _has_parquet(p) else "❌ missing",
            "files": _file_count(p),
            "size": format_size(_dir_size(p)),
        })
    current += timedelta(days=1)

st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)

st.divider()

st.subheader("Queue Status")
queue = get_queue_status()
if not queue.empty:
    st.dataframe(queue, width="stretch", hide_index=True)
else:
    st.info("Queue is empty or unavailable.")

st.caption("After the queue completes, refresh this page and the Dash app. Dash reads the generated Parquet via DuckDB.")
