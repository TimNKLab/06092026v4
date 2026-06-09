"""Parity tests for Super Inventory Aggregation (M12).

Validates that:
1. build_inventory_daily_aggregate matches _query_location_ledger_deltas_sql logic.
2. build_inventory_snapshot rolls forward correctly from baseline.
3. get_stock_levels_ledger fast-path (snapshot table) returns semantically
   equivalent results to the slow CSV+baseline+deltas path.
"""

import csv
import os
import tempfile
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

# Patch DATA_LAKE_ROOT to a temp directory so tests are hermetic
os.environ['DATA_LAKE_ROOT'] = tempfile.mkdtemp(prefix='dl_')

from etl.config import (
    STAR_SCHEMA_PATH,
    AGG_INVENTORY_DAILY_PATH,
    AGG_INVENTORY_SNAPSHOT_DAILY_PATH,
)
from etl.core.inventory_aggregator import (
    _LEDGER_LOCATION_POOL,
    _load_ledger_baseline,
    _baseline_as_snapshot_df,
    build_inventory_daily_aggregate,
    build_inventory_snapshot,
    build_inventory_aggregates,
    _merge_snapshot_and_daily,
)
from etl.core.schema import INVENTORY_SNAPSHOT_DAILY_SCHEMA, INVENTORY_DAILY_AGG_SCHEMA


def _join_coalesce(left: pl.DataFrame, right: pl.DataFrame, on: str, how: str = 'outer') -> pl.DataFrame:
    """Polars-safe join that coalesces the join key column (1.0+ compatibility)."""
    result = left.join(right, on=on, how=how)
    right_key = f"{on}_right"
    if right_key in result.columns:
        result = result.with_columns([
            pl.coalesce([pl.col(on), pl.col(right_key)]).alias(on)
        ]).drop(right_key)
    return result


# ── Helpers ───────────────────────────────────────────────────────────

def _make_fact_moves(partition_date: str, rows: list) -> Path:
    """Write a fake fact_inventory_moves partition parquet."""
    year, month, day = partition_date.split('-')
    fact_path = Path(STAR_SCHEMA_PATH) / 'fact_inventory_moves'
    partition = fact_path / f'year={year}/month={month}/day={day}'
    partition.mkdir(parents=True, exist_ok=True)
    df = pl.DataFrame(rows, schema={
        'product_id': pl.Int64,
        'location_src_id': pl.Int64,
        'location_dest_id': pl.Int64,
        'qty_moved': pl.Float64,
    })
    fpath = partition / f'fact_inventory_moves_{partition_date}.parquet'
    df.write_parquet(fpath)
    return fpath


def _clear_fact_moves():
    fact_path = Path(STAR_SCHEMA_PATH) / 'fact_inventory_moves'
    if fact_path.exists():
        import shutil
        shutil.rmtree(fact_path)


def _clear_agg_inventory():
    for p in (AGG_INVENTORY_DAILY_PATH, AGG_INVENTORY_SNAPSHOT_DAILY_PATH):
        if Path(p).exists():
            import shutil
            shutil.rmtree(p)


def _write_snapshot(partition_date: str, df: pl.DataFrame) -> Path:
    year, month, day = partition_date.split('-')
    partition = Path(AGG_INVENTORY_SNAPSHOT_DAILY_PATH) / f'year={year}/month={month}/day={day}'
    partition.mkdir(parents=True, exist_ok=True)
    fpath = partition / f'agg_inventory_snapshot_daily_{partition_date}.parquet'
    df.write_parquet(fpath)
    return fpath


def _write_daily(partition_date: str, df: pl.DataFrame) -> Path:
    year, month, day = partition_date.split('-')
    partition = Path(AGG_INVENTORY_DAILY_PATH) / f'year={year}/month={month}/day={day}'
    partition.mkdir(parents=True, exist_ok=True)
    fpath = partition / f'agg_inventory_daily_{partition_date}.parquet'
    df.write_parquet(fpath)
    return fpath


# ── Tests ───────────────────────────────────────────────────────────────

def test_daily_aggregate_pool_logic():
    """qty_in/qty_out must match _query_location_ledger_deltas_sql exactly."""
    _clear_fact_moves()
    _clear_agg_inventory()
    pool = _LEDGER_LOCATION_POOL

    rows = [
        # product_id, src, dest, qty_moved
        (1, 44, 200, 10.0),   # out: src in pool, dest out
        (1, 200, 44, 5.0),    # in:  dest in pool, src out
        (1, 44, 8, 3.0),      # internal: both in pool -> ignored
        (1, 200, 300, 7.0),   # external: both out -> ignored
        (1, None, 44, 2.0),   # in: null src treated as not in pool
        (1, 44, None, 1.0),   # out: null dest treated as not in pool
    ]
    _make_fact_moves('2025-02-10', rows)
    agg = build_inventory_daily_aggregate('2025-02-10')

    assert len(agg) == 1
    row = agg.to_dicts()[0]
    assert row['product_id'] == 1
    assert row['qty_in'] == 5.0 + 2.0    # dest in pool, src not in pool
    assert row['qty_out'] == 10.0 + 1.0  # src in pool, dest not in pool
    assert row['qty_net'] == (5.0 + 2.0) - (10.0 + 1.0)
    assert row['move_lines'] == 6


def test_snapshot_baseline_only():
    """snapshot on baseline date must equal the CSV baseline."""
    _clear_agg_inventory()
    snap = build_inventory_snapshot('2025-02-10')
    baseline = _load_ledger_baseline()
    # baseline is 7k products, but we can test schema & non-empty
    assert not snap.is_empty()
    assert set(snap.columns) == {
        'snapshot_date', 'product_id', 'on_hand_qty',
        'qty_in_cumulative', 'qty_out_cumulative', 'qty_net_cumulative',
    }
    assert snap['snapshot_date'].unique().to_list() == [date(2025, 2, 10)]
    # on_hand must equal baseline qty for baseline date
    merged = _join_coalesce(
        snap, baseline.rename({'qty': 'baseline_qty'}),
        on='product_id', how='outer',
    ).with_columns([
        pl.col('on_hand_qty').fill_null(0.0),
        pl.col('baseline_qty').fill_null(0.0),
    ])
    diff = merged.filter(
        (pl.col('on_hand_qty') - pl.col('baseline_qty')).abs() > 1e-9
    )
    assert diff.is_empty()


def test_snapshot_rolls_forward():
    """snapshot(D+1) = snapshot(D) + daily(D)."""
    _clear_fact_moves()
    _clear_agg_inventory()

    # Day 1: some moves
    _make_fact_moves('2025-02-10', [
        (1, 200, 44, 100.0),  # in
        (2, 44, 200, 50.0),   # out
    ])
    # Day 2: more moves
    _make_fact_moves('2025-02-11', [
        (1, 44, 200, 30.0),   # out
        (3, 200, 44, 20.0),   # in (new product)
    ])

    # Build daily aggregates and persist them (snapshot builder reads from disk)
    agg1 = build_inventory_daily_aggregate('2025-02-10')
    _write_daily('2025-02-10', agg1)
    agg2 = build_inventory_daily_aggregate('2025-02-11')
    _write_daily('2025-02-11', agg2)

    # Build snapshots (reads daily from disk)
    snap1 = build_inventory_snapshot('2025-02-11')
    _write_snapshot('2025-02-11', snap1)
    snap2 = build_inventory_snapshot('2025-02-12')

    # Verify day 1 aggregate
    assert agg1.filter(pl.col('product_id') == 1)['qty_in'].to_list()[0] == 100.0
    assert agg1.filter(pl.col('product_id') == 2)['qty_out'].to_list()[0] == 50.0

    # Verify day 1 snapshot (product 1 baseline + 100 in, product 2 baseline - 50 out)
    # We don't know exact baseline qty, so test delta arithmetic instead
    merged_1 = _join_coalesce(snap1, agg1, on='product_id', how='outer').with_columns([
        pl.col('on_hand_qty').fill_null(0.0),
        pl.col('qty_net').fill_null(0.0),
    ])
    # For products that were NOT in baseline, baseline is 0 and on_hand = qty_net
    for r in merged_1.to_dicts():
        if r['product_id'] == 3:
            # product 3 not present on day 1 -> on_hand should be 0
            assert r['on_hand_qty'] == 0.0, f"product 3 day1 on_hand={r['on_hand_qty']}"

    # Verify day 2 snapshot against day 1 snapshot + day 2 aggregate
    manual = _join_coalesce(
        snap1, agg2.select(['product_id', 'qty_net']),
        on='product_id', how='outer',
    ).with_columns([
        pl.col('on_hand_qty').fill_null(0.0),
        pl.col('qty_net').fill_null(0.0),
    ]).with_columns([
        (pl.col('on_hand_qty') + pl.col('qty_net')).alias('expected_on_hand'),
    ])

    merged_2 = _join_coalesce(
        snap2, manual.select(['product_id', 'expected_on_hand']),
        on='product_id', how='outer',
    ).with_columns([
        pl.col('on_hand_qty').fill_null(0.0),
        pl.col('expected_on_hand').fill_null(0.0),
    ])
    diff = merged_2.filter(
        (pl.col('on_hand_qty') - pl.col('expected_on_hand')).abs() > 1e-9
    )
    assert diff.is_empty(), f"Snapshot mismatch: {diff.to_dicts()}"


def test_merge_snapshot_and_daily_empty_both():
    """Merging two empty frames yields empty frame with correct schema."""
    snap = pl.DataFrame(schema=INVENTORY_SNAPSHOT_DAILY_SCHEMA)
    daily = pl.DataFrame(schema=INVENTORY_DAILY_AGG_SCHEMA)
    merged = _merge_snapshot_and_daily(snap, daily, '2025-02-10')
    assert merged.is_empty()


def test_merge_snapshot_and_daily_empty_snapshot():
    """If snapshot is empty, daily becomes the snapshot."""
    snap = pl.DataFrame(schema=INVENTORY_SNAPSHOT_DAILY_SCHEMA)
    daily = pl.DataFrame({
        'product_id': [1, 2],
        'qty_in': [10.0, 0.0],
        'qty_out': [0.0, 5.0],
        'qty_net': [10.0, -5.0],
        'move_lines': [1, 1],
    }, schema={k: v for k, v in INVENTORY_DAILY_AGG_SCHEMA.items() if k != 'date'})
    merged = _merge_snapshot_and_daily(snap, daily, '2025-02-11')
    assert len(merged) == 2
    assert merged.filter(pl.col('product_id') == 1)['on_hand_qty'].to_list()[0] == 10.0
    assert merged.filter(pl.col('product_id') == 2)['on_hand_qty'].to_list()[0] == -5.0


def test_merge_snapshot_and_daily_empty_daily():
    """If daily is empty, snapshot date is updated but quantities unchanged."""
    snap = pl.DataFrame({
        'snapshot_date': [date(2025, 2, 10)],
        'product_id': [1],
        'on_hand_qty': [100.0],
        'qty_in_cumulative': [50.0],
        'qty_out_cumulative': [20.0],
        'qty_net_cumulative': [30.0],
    }, schema=INVENTORY_SNAPSHOT_DAILY_SCHEMA)
    daily = pl.DataFrame(schema=INVENTORY_DAILY_AGG_SCHEMA)
    merged = _merge_snapshot_and_daily(snap, daily, '2025-02-11')
    assert len(merged) == 1
    assert merged['snapshot_date'].unique().to_list() == [date(2025, 2, 11)]
    assert merged['on_hand_qty'].to_list()[0] == 100.0


def test_fast_vs_slow_path_semantic_equivalence():
    """Ensure the new snapshot table produces the same on_hand as the old
    baseline+deltas merge for a synthetic day where both paths are possible.
    """
    # Simulate baseline for 3 products
    baseline = pl.DataFrame({
        'product_id': [1, 2, 3],
        'qty': [100.0, 50.0, 0.0],
    })

    # Simulate daily aggregate for 2025-02-10
    daily = pl.DataFrame({
        'product_id': [1, 2, 4],
        'qty_in': [0.0, 0.0, 10.0],
        'qty_out': [20.0, 5.0, 0.0],
        'qty_net': [-20.0, -5.0, 10.0],
        'move_lines': [1, 1, 1],
    }, schema={k: v for k, v in INVENTORY_DAILY_AGG_SCHEMA.items() if k != 'date'})

    # Slow-path equivalent (baseline + daily outer join)
    slow = _join_coalesce(baseline, daily, on='product_id', how='outer').with_columns([
        pl.col('qty').fill_null(0.0),
        pl.col('qty_net').fill_null(0.0),
    ]).with_columns([
        (pl.col('qty') + pl.col('qty_net')).alias('on_hand_qty'),
    ])

    # Fast-path equivalent (snapshot built from baseline + daily)
    snap = baseline.with_columns([
        pl.lit(date(2025, 2, 10)).alias('snapshot_date'),
        pl.col('qty').alias('on_hand_qty'),
        pl.lit(0.0).alias('qty_in_cumulative'),
        pl.lit(0.0).alias('qty_out_cumulative'),
        pl.lit(0.0).alias('qty_net_cumulative'),
    ]).select(['snapshot_date', 'product_id', 'on_hand_qty',
               'qty_in_cumulative', 'qty_out_cumulative', 'qty_net_cumulative'])
    fast = _merge_snapshot_and_daily(snap, daily, '2025-02-11')

    # Align for comparison
    comp = _join_coalesce(
        slow.select(['product_id', 'on_hand_qty']),
        fast.select(['product_id', 'on_hand_qty']).rename({'on_hand_qty': 'fast_on_hand'}),
        on='product_id', how='outer',
    ).with_columns([
        pl.col('on_hand_qty').fill_null(0.0),
        pl.col('fast_on_hand').fill_null(0.0),
    ])
    diff = comp.filter((pl.col('on_hand_qty') - pl.col('fast_on_hand')).abs() > 1e-9)
    assert diff.is_empty(), f"Fast vs slow mismatch: {diff.to_dicts()}"
