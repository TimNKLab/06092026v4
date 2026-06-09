import streamlit as st
import pandas as pd
import sys
import os
from datetime import date

# Ensure import paths resolve
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from admin.theme import apply_cohere_theme
from etl.config import DATA_LAKE_ROOT
from services.duckdb_connector import _query_conn

st.set_page_config(page_title="Inventory Diagnostics", page_icon="🧪", layout="wide")
apply_cohere_theme()

st.title("🧪 Inventory Diagnostics")
st.markdown(
    """
Diagnostic tools for checking whether inventory movement metrics are based on **actual stock moves**,
not inferred accounting identities.

Current focus: **Sell-through Units Received**.
"""
)

st.info(
    "Correct sell-through uses actual inbound movements from `fact_inventory_moves`: "
    "destination internal + source non-internal. **Inventory adjustments are excluded** "
    "(`units_received` = supplier + production inbound only); adjustments are shown separately as "
    "`adjustment_in`. It should not use `end_on_hand - begin_on_hand + units_sold`."
)

col1, col2 = st.columns([2, 1])
with col1:
    selected_range = st.date_input(
        "Date Range",
        value=(date(2025, 2, 10), date(2025, 2, 11)),
        help="Compare actual inbound receipts vs the old inferred formula for this range.",
    )
with col2:
    st.metric("DATA_LAKE_ROOT", str(DATA_LAKE_ROOT))

if isinstance(selected_range, (tuple, list)) and len(selected_range) == 2:
    start_date, end_date = selected_range
else:
    start_date = end_date = selected_range

if start_date > end_date:
    start_date, end_date = end_date, start_date


def run_sell_through_diagnostic(start_date: date, end_date: date) -> tuple[dict, pd.DataFrame]:
    with _query_conn() as conn:
        df = conn.execute(
            """
            WITH begin_stock AS (
                SELECT q.product_id, SUM(q.quantity) AS begin_on_hand
                FROM fact_stock_on_hand_snapshot q
                JOIN dim_locations l ON q.location_id = l.location_id
                WHERE q.snapshot_date = (
                    SELECT MAX(snapshot_date)
                    FROM fact_stock_on_hand_snapshot
                    WHERE snapshot_date <= ?
                )
                  AND l.location_usage = 'internal'
                GROUP BY q.product_id
            ),
            end_stock AS (
                SELECT q.product_id, SUM(q.quantity) AS end_on_hand
                FROM fact_stock_on_hand_snapshot q
                JOIN dim_locations l ON q.location_id = l.location_id
                WHERE q.snapshot_date = (
                    SELECT MAX(snapshot_date)
                    FROM fact_stock_on_hand_snapshot
                    WHERE snapshot_date <= ?
                )
                  AND l.location_usage = 'internal'
                GROUP BY q.product_id
            ),
            sales AS (
                SELECT product_id, SUM(quantity) AS units_sold
                FROM agg_sales_daily_by_product
                WHERE date >= ? AND date < ? + INTERVAL 1 DAY
                GROUP BY product_id
            ),
            actual_receipts AS (
                -- Mirror services/inventory_metrics.get_sell_through_analysis():
                -- actual_units_received = supplier + production inbound, EXCLUDING
                -- inventory adjustments. `adjustment_in` is shown separately.
                SELECT
                    m.product_id,
                    SUM(
                        CASE WHEN NOT (COALESCE(TRY_CAST(m.inventory_adjustment_flag AS BOOLEAN), FALSE)
                                       OR COALESCE(m.movement_type, '') = 'adjustment'
                                       OR COALESCE(src.location_usage, '') = 'inventory')
                             AND COALESCE(src.location_usage, '') IN ('supplier', 'production')
                             THEN ABS(COALESCE(m.qty_moved, 0)) ELSE 0 END
                    ) AS actual_units_received,
                    SUM(
                        CASE WHEN COALESCE(src.location_usage, '') = 'supplier'
                             THEN ABS(COALESCE(m.qty_moved, 0)) ELSE 0 END
                    ) AS supplier_incoming,
                    SUM(
                        CASE WHEN COALESCE(src.location_usage, '') = 'production'
                             THEN ABS(COALESCE(m.qty_moved, 0)) ELSE 0 END
                    ) AS production_in,
                    SUM(
                        CASE WHEN COALESCE(TRY_CAST(m.inventory_adjustment_flag AS BOOLEAN), FALSE)
                                  OR COALESCE(m.movement_type, '') = 'adjustment'
                                  OR COALESCE(src.location_usage, '') = 'inventory'
                             THEN ABS(COALESCE(m.qty_moved, 0)) ELSE 0 END
                    ) AS adjustment_in
                FROM fact_inventory_moves m
                JOIN dim_locations dest ON m.location_dest_id = dest.location_id
                LEFT JOIN dim_locations src ON m.location_src_id = src.location_id
                WHERE m.movement_date >= ?::TIMESTAMP
                  AND m.movement_date < ?::DATE + INTERVAL 1 DAY
                  AND dest.location_usage = 'internal'
                  AND COALESCE(src.location_usage, '') <> 'internal'
                GROUP BY m.product_id
            ),
            all_products AS (
                SELECT product_id FROM begin_stock
                UNION SELECT product_id FROM end_stock
                UNION SELECT product_id FROM sales
                UNION SELECT product_id FROM actual_receipts
            )
            SELECT
                ap.product_id,
                COALESCE(p.product_name, 'Product ' || ap.product_id::VARCHAR) AS product_name,
                COALESCE(p.product_category, 'Unknown') AS product_category,
                COALESCE(b.begin_on_hand, 0) AS begin_on_hand,
                COALESCE(e.end_on_hand, 0) AS end_on_hand,
                COALESCE(s.units_sold, 0) AS units_sold,
                COALESCE(r.actual_units_received, 0) AS actual_units_received,
                GREATEST(
                    COALESCE(e.end_on_hand, 0) - COALESCE(b.begin_on_hand, 0) + COALESCE(s.units_sold, 0),
                    0
                ) AS inferred_units_received_old,
                COALESCE(r.supplier_incoming, 0) AS supplier_incoming,
                COALESCE(r.production_in, 0) AS production_in,
                COALESCE(r.adjustment_in, 0) AS adjustment_in
            FROM all_products ap
            LEFT JOIN begin_stock b ON ap.product_id = b.product_id
            LEFT JOIN end_stock e ON ap.product_id = e.product_id
            LEFT JOIN sales s ON ap.product_id = s.product_id
            LEFT JOIN actual_receipts r ON ap.product_id = r.product_id
            LEFT JOIN dim_products p ON ap.product_id = p.product_id
            """,
            [start_date, end_date, start_date, end_date, start_date, end_date],
        ).fetchdf()

    if df.empty:
        return {
            "actual_units_received": 0.0,
            "inferred_units_received_old": 0.0,
            "units_sold": 0.0,
            "delta": 0.0,
            "rows": 0,
        }, df

    numeric_cols = [
        "begin_on_hand", "end_on_hand", "units_sold", "actual_units_received",
        "inferred_units_received_old", "supplier_incoming", "production_in", "adjustment_in",
    ]
    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
    df["delta_actual_vs_inferred"] = df["actual_units_received"] - df["inferred_units_received_old"]
    df["abs_delta"] = df["delta_actual_vs_inferred"].abs()

    summary = {
        "actual_units_received": float(df["actual_units_received"].sum()),
        "inferred_units_received_old": float(df["inferred_units_received_old"].sum()),
        "units_sold": float(df["units_sold"].sum()),
        "delta": float(df["delta_actual_vs_inferred"].sum()),
        "rows": int(len(df)),
    }
    return summary, df.sort_values("abs_delta", ascending=False)


if st.button("Run Sell-through Diagnostic", type="primary"):
    try:
        with st.spinner("Querying inventory movement diagnostics..."):
            summary, df = run_sell_through_diagnostic(start_date, end_date)

        st.subheader("Summary")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Actual Units Received", f"{summary['actual_units_received']:,.0f}")
        m2.metric("Old Inferred Received", f"{summary['inferred_units_received_old']:,.0f}")
        m3.metric("Units Sold", f"{summary['units_sold']:,.0f}")
        m4.metric("Actual - Inferred", f"{summary['delta']:,.0f}")

        if df.empty:
            st.warning("No data found for this range.")
        else:
            st.subheader("Largest Product-Level Differences")
            show_cols = [
                "product_id", "product_name", "product_category", "begin_on_hand", "end_on_hand",
                "units_sold", "actual_units_received", "inferred_units_received_old",
                "delta_actual_vs_inferred", "supplier_incoming", "production_in", "adjustment_in",
            ]
            st.dataframe(df[show_cols].head(500), width="stretch", hide_index=True)

            st.download_button(
                "Download diagnostic CSV",
                df[show_cols].to_csv(index=False).encode("utf-8"),
                file_name=f"sell_through_diagnostic_{start_date}_{end_date}.csv",
                mime="text/csv",
            )
    except Exception as e:
        st.error(f"Diagnostic failed: {e}")

st.caption(
    "If Actual Units Received is zero or unexpectedly low, check whether `fact_inventory_moves` exists for the selected range "
    "and whether `dim_locations.location_usage` is populated correctly."
)
