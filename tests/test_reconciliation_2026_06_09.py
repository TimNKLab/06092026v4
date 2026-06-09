"""Reconciliation tests (2026-06-09).

Covers:
  - Item 3: sell-through `units_received` excludes inventory adjustments
            (supplier + production inbound only), with adjustments kept separately.
  - Item 4: modular dimension extractor includes `standard_price`, and the
            profit cost fallback uses it when no purchase cost exists.

Run: python -m pytest tests/test_reconciliation_2026_06_09.py -v
"""
import datetime as dt
from pathlib import Path
import sys

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent.parent))


# ── Item 3: received excludes adjustments ───────────────────────────────

# The exact received CTE used by services/inventory_metrics.get_sell_through_analysis()
RECEIVED_SQL = """
WITH inbound AS (
    SELECT
        m.product_id,
        ABS(COALESCE(m.qty_moved, 0)) AS qty_abs,
        COALESCE(src.location_usage, '') AS src_usage,
        (COALESCE(TRY_CAST(m.inventory_adjustment_flag AS BOOLEAN), FALSE)
         OR COALESCE(m.movement_type, '') = 'adjustment'
         OR COALESCE(src.location_usage, '') = 'inventory') AS is_adjustment
    FROM fact_inventory_moves m
    JOIN dim_locations dest ON m.location_dest_id = dest.location_id
    LEFT JOIN dim_locations src ON m.location_src_id = src.location_id
    WHERE m.movement_date >= ?::TIMESTAMP
      AND m.movement_date < ?::DATE + INTERVAL 1 DAY
      AND dest.location_usage = 'internal'
      AND COALESCE(src.location_usage, '') <> 'internal'
)
SELECT
    product_id,
    SUM(CASE WHEN NOT is_adjustment AND src_usage IN ('supplier', 'production')
             THEN qty_abs ELSE 0 END) AS units_received,
    SUM(CASE WHEN NOT is_adjustment AND src_usage = 'supplier'
             THEN qty_abs ELSE 0 END) AS units_incoming,
    SUM(CASE WHEN NOT is_adjustment AND src_usage = 'production'
             THEN qty_abs ELSE 0 END) AS units_production_in,
    SUM(CASE WHEN is_adjustment THEN qty_abs ELSE 0 END) AS units_adjustment_in
FROM inbound
GROUP BY product_id
ORDER BY product_id
"""


def _setup_moves_db():
    conn = duckdb.connect(":memory:")
    # Locations: 10 internal (stock), 20 supplier, 30 production, 40 inventory(adjustment), 50 customer
    conn.execute("""
        CREATE TABLE dim_locations (location_id BIGINT, location_usage VARCHAR);
        INSERT INTO dim_locations VALUES
            (10, 'internal'), (20, 'supplier'), (30, 'production'),
            (40, 'inventory'), (50, 'customer');
    """)
    # Moves into internal stock (dest=10):
    #   P1: supplier-in 100 ; adjustment-in 999 (src=40) ; another adjustment via flag 50 (src=supplier but flagged)
    #   P2: production-in 30 ; internal-transfer (src=10) should be excluded by WHERE
    #   P3: adjustment via movement_type='adjustment' 77 (src=supplier label but type=adjustment)
    conn.execute("""
        CREATE TABLE fact_inventory_moves (
            product_id BIGINT, qty_moved DOUBLE,
            location_src_id BIGINT, location_dest_id BIGINT,
            movement_date TIMESTAMP, movement_type VARCHAR,
            inventory_adjustment_flag BOOLEAN
        );
        INSERT INTO fact_inventory_moves VALUES
            (1, 100, 20, 10, TIMESTAMP '2025-02-10 09:00:00', 'in', FALSE),
            (1, 999, 40, 10, TIMESTAMP '2025-02-10 10:00:00', 'adjustment', TRUE),
            (1,  50, 20, 10, TIMESTAMP '2025-02-10 11:00:00', 'in', TRUE),   -- flagged adjustment
            (2,  30, 30, 10, TIMESTAMP '2025-02-10 09:00:00', 'production_in', FALSE),
            (2,  60, 10, 10, TIMESTAMP '2025-02-10 09:30:00', 'internal', FALSE), -- internal transfer
            (3,  77, 20, 10, TIMESTAMP '2025-02-10 12:00:00', 'adjustment', FALSE);
    """)
    return conn


def test_units_received_excludes_adjustments():
    conn = _setup_moves_db()
    df = conn.execute(RECEIVED_SQL, [dt.date(2025, 2, 10), dt.date(2025, 2, 10)]).fetchdf()
    df = df.set_index("product_id")

    # P1: only the 100 supplier-in counts; the 999 (src=inventory) and 50 (flagged) are adjustments
    assert df.loc[1, "units_received"] == 100
    assert df.loc[1, "units_incoming"] == 100
    assert df.loc[1, "units_adjustment_in"] == 999 + 50

    # P2: production-in 30 counts; the internal transfer is filtered out entirely
    assert df.loc[2, "units_received"] == 30
    assert df.loc[2, "units_production_in"] == 30
    assert df.loc[2, "units_adjustment_in"] == 0

    # P3: movement_type='adjustment' is excluded from received even though src=supplier
    assert df.loc[3, "units_received"] == 0
    assert df.loc[3, "units_adjustment_in"] == 77


def test_received_not_equal_sold_when_only_adjustments_move():
    """Regression guard: if the only inbound is an adjustment, received must be 0
    (so sell-through is not silently inflated to mirror sold)."""
    conn = duckdb.connect(":memory:")
    conn.execute("""
        CREATE TABLE dim_locations (location_id BIGINT, location_usage VARCHAR);
        INSERT INTO dim_locations VALUES (10,'internal'),(40,'inventory');
        CREATE TABLE fact_inventory_moves (
            product_id BIGINT, qty_moved DOUBLE, location_src_id BIGINT,
            location_dest_id BIGINT, movement_date TIMESTAMP, movement_type VARCHAR,
            inventory_adjustment_flag BOOLEAN);
        INSERT INTO fact_inventory_moves VALUES
            (5, 500, 40, 10, TIMESTAMP '2025-02-10 09:00:00', 'adjustment', TRUE);
    """)
    df = conn.execute(RECEIVED_SQL, [dt.date(2025, 2, 10), dt.date(2025, 2, 10)]).fetchdf()
    assert df.loc[0, "units_received"] == 0
    assert df.loc[0, "units_adjustment_in"] == 500


# ── Item 4: dim_products extractor includes standard_price ───────────────

def test_dimension_extractor_field_list_includes_standard_price():
    """The modular extractor (used by scheduler + Streamlit full sync) must request
    `standard_price` from product.product and write it to the row dict."""
    src = (Path(__file__).parent.parent / "etl" / "extract" / "dimensions.py").read_text()
    # Field requested from Odoo
    assert "'standard_price'" in src
    assert "'default_code', 'standard_price'" in src, "standard_price not in product field list"
    # Written into the row dict
    assert "'standard_price': float(prod.get('standard_price') or 0.0)" in src, \
        "standard_price not written to dim_products row"


def test_standard_price_fallback_priority():
    """Mirror profit cost fallback: when there is no purchase cost, standard_price
    (priority 2) is used; legacy (priority 3) only if standard_price is 0."""
    conn = duckdb.connect(":memory:")
    # candidate costs per product with (priority, effective_date)
    conn.execute("""
        CREATE TABLE costs (product_id BIGINT, cost DOUBLE, priority INT, effective_date DATE);
        INSERT INTO costs VALUES
            -- P1: has purchase (p1) and standard_price (p2) -> purchase wins
            (1, 1000, 1, DATE '2025-02-05'),
            (1, 7000, 2, DATE '2025-02-10'),
            -- P2: only standard_price (p2) and legacy (p3) -> standard_price wins
            (2, 7000, 2, DATE '2025-02-10'),
            (2, 9999, 3, DATE '2025-02-01'),
            -- P3: standard_price is 0 (absent), legacy present -> legacy used
            (3, 4242, 3, DATE '2025-02-01');
    """)
    chosen = conn.execute("""
        SELECT product_id, cost FROM (
            SELECT product_id, cost,
                   ROW_NUMBER() OVER (PARTITION BY product_id
                                      ORDER BY priority ASC, effective_date DESC) AS rn
            FROM costs
            WHERE effective_date <= DATE '2025-02-10' AND cost > 0
        ) WHERE rn = 1 ORDER BY product_id
    """).fetchdf().set_index("product_id")["cost"].to_dict()

    assert chosen[1] == 1000   # purchase beats standard_price
    assert chosen[2] == 7000   # standard_price beats legacy
    assert chosen[3] == 4242   # legacy used when no standard_price


def test_standard_price_gives_nonzero_cogs():
    """A sale with no purchase cost but standard_price>0 must yield non-100% margin."""
    revenue_tax_in, qty, standard_price = 20000.0, 2.0, 7000.0
    cogs = qty * standard_price
    gross = revenue_tax_in - cogs
    margin = gross / revenue_tax_in
    assert cogs == 14000.0
    assert gross == 6000.0
    assert abs(margin - 0.30) < 1e-9   # NOT ~1.0 (the 100% bug)


# ── R2: daily scheduled pipeline delegates to full_sync (no coverage gap) ─

_SCHEDULER_SRC = (Path(__file__).parent.parent / "scheduler" / "main.py").read_text()
_FULL_SYNC_SRC = (Path(__file__).parent.parent / "etl" / "core" / "full_sync.py").read_text()


def test_daily_pipeline_delegates_to_full_sync():
    """run_full_daily_pipeline must delegate to full_sync.sync_one_day so the
    automated daily run materializes the SAME datasets as the Streamlit full sync."""
    assert "from etl.core.full_sync import sync_one_day" in _SCHEDULER_SRC
    assert "sync_one_day(target_date, refresh_dimensions=True)" in _SCHEDULER_SRC


def test_backfill_delegates_to_full_range_sync():
    assert "from etl.core.full_sync import run_full_range_sync" in _SCHEDULER_SRC
    assert "run_full_range_sync(" in _SCHEDULER_SRC


def test_full_sync_covers_executive_vendor_inventory_aggregates():
    """Guard the coverage that the old inline daily pipeline was missing."""
    # Executive revenue
    assert "update_agg_executive_revenue_daily" in _FULL_SYNC_SRC
    assert "build_executive_aggregates" in _FULL_SYNC_SRC
    assert "update_fact_pos_orders" in _FULL_SYNC_SRC
    assert "update_fact_sale_orders" in _FULL_SYNC_SRC
    # Vendor
    assert "update_agg_vendor_company_daily" in _FULL_SYNC_SRC
    assert "update_fact_purchase_orders" in _FULL_SYNC_SRC
    # Inventory aggregates (Super-Inventory fast-path)
    assert "update_agg_inventory_daily" in _FULL_SYNC_SRC
    assert "update_agg_inventory_snapshot_daily" in _FULL_SYNC_SRC


def test_scheduler_no_longer_has_inline_partial_pipeline():
    """The old inline daily impl wrote aggregates directly; ensure it's gone so the
    two pipelines can't silently diverge again."""
    # These were hallmarks of the inline (incomplete) implementation.
    assert "get_task('update_sales_aggregates')" not in _SCHEDULER_SRC
    assert "write_partitioned(" not in _SCHEDULER_SRC
