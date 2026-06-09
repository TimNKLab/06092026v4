import streamlit as st
import pandas as pd
import sys
import os
from datetime import date, datetime, timedelta
from pathlib import Path

# Ensure import paths resolve
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from admin.theme import apply_cohere_theme
from admin.core import enqueue_task, get_queue_status, format_size
from etl.config import DATA_LAKE_ROOT, AGG_VENDOR_COMPANY_DAILY_PATH, DIM_PARTNERS_FILE

st.set_page_config(page_title="Vendor Aggregates", page_icon="🏢", layout="wide")
apply_cohere_theme()

st.title("🏢 Vendor Company Aggregates")
st.markdown(
    """
Build `agg_vendor_company_daily` so **Vendor Performance** can query company-level vendor metrics quickly.

Business rule: individual vendor contacts such as **Ryan / Feby / Aziz** are rolled up to their parent/commercial company,
for example **Lovani Beauty Indonesia PT**.
"""
)


def _date_range_to_str(value):
    if isinstance(value, tuple) and len(value) == 2:
        return f"{value[0]} to {value[1]}"
    if isinstance(value, list) and len(value) == 2:
        return f"{value[0]} to {value[1]}"
    return str(value)


def _iter_dates(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _partition_path(base_path: str, d: date) -> Path:
    return Path(base_path) / f"year={d.year:04d}" / f"month={d.month:02d}" / f"day={d.day:02d}"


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


st.subheader("Build / Rebuild Aggregate")

col1, col2 = st.columns([2, 1])
with col1:
    default_start = date(2025, 2, 1)
    default_end = date(2025, 2, 28)
    selected_range = st.date_input(
        "Date Range",
        value=(default_start, default_end),
        help="Range of PO dates to aggregate. The job will build one partition per day.",
    )
with col2:
    refresh_partners = st.checkbox(
        "Refresh dim_partners first",
        value=True,
        help="Recommended after changing Odoo contacts/company relationships.",
    )

if isinstance(selected_range, tuple) and len(selected_range) == 2:
    start_date, end_date = selected_range
elif isinstance(selected_range, list) and len(selected_range) == 2:
    start_date, end_date = selected_range
else:
    start_date = end_date = selected_range

if start_date > end_date:
    start_date, end_date = end_date, start_date

target_date_str = f"{start_date} to {end_date}" if start_date != end_date else str(start_date)

st.info(
    f"This will enqueue `{target_date_str}` for `vendor_company_aggregate`. "
    "The scheduler will process the queue in the background."
)

button_col1, button_col2 = st.columns([1, 1])
with button_col1:
    if st.button("Enqueue Vendor Aggregate", type="primary"):
        try:
            if refresh_partners:
                enqueue_task("refresh_dim_partners", str(start_date))
            enqueue_task("vendor_company_aggregate", target_date_str)
            if refresh_partners:
                st.success("Queued `refresh_dim_partners` then `vendor_company_aggregate`.")
            else:
                st.success("Queued `vendor_company_aggregate`.")
        except Exception as e:
            st.error(f"Failed to enqueue: {e}")

with button_col2:
    if st.button("Refresh Page"):
        st.rerun()

st.divider()

st.subheader("Current Aggregate Coverage")

agg_root = Path(AGG_VENDOR_COMPANY_DAILY_PATH)
dim_partners = Path(DIM_PARTNERS_FILE)

metric_cols = st.columns(4)
with metric_cols[0]:
    st.metric("DATA_LAKE_ROOT", str(DATA_LAKE_ROOT))
with metric_cols[1]:
    st.metric("Aggregate Files", _file_count(agg_root))
with metric_cols[2]:
    st.metric("Aggregate Size", format_size(_dir_size(agg_root)))
with metric_cols[3]:
    st.metric("dim_partners", "Present" if dim_partners.exists() else "Missing")

coverage_rows = []
for d in _iter_dates(start_date, end_date):
    p = _partition_path(AGG_VENDOR_COMPANY_DAILY_PATH, d)
    coverage_rows.append({
        "date": d.isoformat(),
        "status": "✅ built" if _has_parquet(p) else "❌ missing",
        "files": _file_count(p),
        "size": format_size(_dir_size(p)),
        "path": str(p),
    })

coverage_df = pd.DataFrame(coverage_rows)
st.dataframe(coverage_df, width="stretch", hide_index=True)

st.divider()

st.subheader("Queue Status")
df = get_queue_status()
if not df.empty:
    st.dataframe(df, width="stretch", hide_index=True)
else:
    st.info("Queue is empty or unavailable.")

st.caption(
    "Tip: after the queue completes, refresh this page. Vendor Performance will automatically use "
    "`agg_vendor_company_daily` when partitions are available, and fallback to raw joins otherwise."
)
