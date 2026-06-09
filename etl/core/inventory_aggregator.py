"""Inventory aggregator — daily rollup and rolling snapshot from fact_inventory_moves.

Replaces the expensive real-time scan of `fact_inventory_moves` in
`services/inventory_metrics.py` with pre-computed aggregates.

Semantics (exact parity with _query_location_ledger_deltas_sql):
- qty_in  = ABS(qty_moved) when dest_id IN pool AND src_id NOT IN pool
- qty_out = ABS(qty_moved) when src_id IN pool AND dest_id NOT IN pool
- qty_net = qty_in - qty_out
- Null/empty location_src_id / location_dest_id treated as NOT in pool (fill_null(-1))
- Internal transfers (both in pool) = ignored
- External transfers (both out) = ignored

Snapshot semantics:
- snapshot(D) = baseline + sum(daily_aggregate from baseline_date to D-1)
- Equivalently: snapshot(D) = snapshot(D-1) + daily_aggregate(D-1)
- Example: snapshot(2025-02-10) = baseline (no moves included)
           snapshot(2025-02-11) = baseline + daily_aggregate(2025-02-10)
"""

import csv
import logging
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, Set

import polars as pl

from etl.config import (
    DATA_LAKE_ROOT,
    STAR_SCHEMA_PATH,
    AGG_INVENTORY_DAILY_PATH,
    AGG_INVENTORY_SNAPSHOT_DAILY_PATH,
)
from etl.core.schema import (
    INVENTORY_DAILY_AGG_SCHEMA,
    INVENTORY_SNAPSHOT_DAILY_SCHEMA,
    partition_path,
    read_parquet_or_empty,
)

logger = logging.getLogger(__name__)

# ── Constants ──────────────────────────────────────────────────────────

_LEDGER_BASELINE_TS = datetime(2025, 2, 10, 7, 0, 0)
_LEDGER_LOCATION_POOL: Set[int] = {44, 8, 154, 155, 156, 53, 157, 158}
_LEDGER_BASELINE_FILENAME = 'reconcile stocks.csv'
STOCK_LEDGER_BASELINE_DATE = _LEDGER_BASELINE_TS.date()


# ── Baseline CSV helpers ─────────────────────────────────────────────

def _resolve_ledger_baseline_path() -> Path:
    env_path = os.environ.get('STOCK_LEDGER_BASELINE_PATH')
    if env_path:
        return Path(env_path)
    data_lake_path = Path(DATA_LAKE_ROOT) / 'star-schema' / _LEDGER_BASELINE_FILENAME
    if data_lake_path.exists():
        return data_lake_path
    return Path(__file__).resolve().parents[2] / _LEDGER_BASELINE_FILENAME


def _load_ledger_baseline() -> pl.DataFrame:
    """Parse the nested reconcile stocks CSV exactly as inventory_metrics.py does."""
    path = _resolve_ledger_baseline_path()
    rows = []
    with path.open('r', encoding='utf-8', newline='') as f:
        reader = csv.reader(f)
        for outer in reader:
            if not outer:
                continue
            inner_text = outer[0]
            inner = next(csv.reader([inner_text]))
            if not inner or inner[0] == 'Product/ID':
                continue
            product_id = inner[1] if len(inner) > 1 else None
            qty = inner[3] if len(inner) > 3 else None
            rows.append({'product_id': product_id, 'qty': qty})

    if not rows:
        return pl.DataFrame(schema={'product_id': pl.Int64, 'qty': pl.Float64})

    df = pl.DataFrame(rows)
    df = df.with_columns([
        pl.col('product_id').cast(pl.Int64, strict=False),
        pl.col('qty').cast(pl.Float64, strict=False),
    ]).drop_nulls(subset=['product_id'])

    return df.group_by('product_id').agg(pl.sum('qty').alias('qty'))


def _baseline_as_snapshot_df(snapshot_date: str) -> pl.DataFrame:
    """Convert baseline CSV into a snapshot DataFrame."""
    baseline = _load_ledger_baseline()
    if baseline.is_empty():
        return pl.DataFrame(schema=INVENTORY_SNAPSHOT_DAILY_SCHEMA)
    return baseline.with_columns([
        pl.lit(date.fromisoformat(snapshot_date)).alias('snapshot_date'),
        pl.col('qty').alias('on_hand_qty'),
        pl.lit(0.0).alias('qty_in_cumulative'),
        pl.lit(0.0).alias('qty_out_cumulative'),
        pl.lit(0.0).alias('qty_net_cumulative'),
    ]).select([
        'snapshot_date', 'product_id', 'on_hand_qty',
        'qty_in_cumulative', 'qty_out_cumulative', 'qty_net_cumulative',
    ])


# ── Daily aggregate builder ────────────────────────────────────────────

def build_inventory_daily_aggregate(target_date: str) -> pl.DataFrame:
    """Build per-product daily in/out/net aggregate from fact_inventory_moves partition.

    Matches _query_location_ledger_deltas_sql logic exactly.
    """
    fact_path = f'{STAR_SCHEMA_PATH}/fact_inventory_moves'
    partition = partition_path(fact_path, target_date)

    df = read_parquet_or_empty(partition, {
        'product_id': pl.Int64,
        'location_src_id': pl.Int64,
        'location_dest_id': pl.Int64,
        'qty_moved': pl.Float64,
    })

    if df.is_empty():
        return pl.DataFrame(schema=INVENTORY_DAILY_AGG_SCHEMA)

    pool = _LEDGER_LOCATION_POOL

    df = df.with_columns([
        pl.col('location_src_id').fill_null(-1).cast(pl.Int64),
        pl.col('location_dest_id').fill_null(-1).cast(pl.Int64),
        pl.col('qty_moved').abs().alias('qty_moved_abs'),
    ])

    in_pool = pl.col('location_dest_id').is_in(pool) & ~pl.col('location_src_id').is_in(pool)
    out_pool = pl.col('location_src_id').is_in(pool) & ~pl.col('location_dest_id').is_in(pool)

    df = df.with_columns([
        pl.when(in_pool).then(pl.col('qty_moved_abs')).otherwise(0.0).alias('qty_in'),
        pl.when(out_pool).then(pl.col('qty_moved_abs')).otherwise(0.0).alias('qty_out'),
    ]).with_columns([
        (pl.col('qty_in') - pl.col('qty_out')).alias('qty_net'),
    ])

    agg = df.group_by('product_id').agg([
        pl.sum('qty_in').alias('qty_in'),
        pl.sum('qty_out').alias('qty_out'),
        pl.sum('qty_net').alias('qty_net'),
        pl.len().alias('move_lines'),
    ]).with_columns([
        pl.lit(date.fromisoformat(target_date)).alias('date'),
    ])

    return agg.select(['date', 'product_id', 'qty_in', 'qty_out', 'qty_net', 'move_lines'])


# ── Snapshot builder ───────────────────────────────────────────────────

def _merge_snapshot_and_daily(
    snapshot_df: pl.DataFrame,
    daily_df: pl.DataFrame,
    next_snapshot_date: str,
) -> pl.DataFrame:
    """Compute next day's snapshot from previous snapshot + daily aggregate."""
    if daily_df.is_empty():
        if snapshot_df.is_empty():
            return pl.DataFrame(schema=INVENTORY_SNAPSHOT_DAILY_SCHEMA)
        return snapshot_df.with_columns([
            pl.lit(date.fromisoformat(next_snapshot_date)).alias('snapshot_date'),
        ])

    if snapshot_df.is_empty():
        # No previous snapshot — daily becomes the snapshot
        result = daily_df.with_columns([
            pl.lit(date.fromisoformat(next_snapshot_date)).alias('snapshot_date'),
            pl.col('qty_net').alias('on_hand_qty'),
            pl.col('qty_in').alias('qty_in_cumulative'),
            pl.col('qty_out').alias('qty_out_cumulative'),
            pl.col('qty_net').alias('qty_net_cumulative'),
        ]).select([
            'snapshot_date', 'product_id', 'on_hand_qty',
            'qty_in_cumulative', 'qty_out_cumulative', 'qty_net_cumulative',
        ])
        return result

    merged = snapshot_df.join(
        daily_df.select(['product_id', 'qty_in', 'qty_out', 'qty_net']),
        on='product_id',
        how='outer',
    )
    # Polars 1.0+ outer join does not coalesce by default; normalize key column
    if 'product_id_right' in merged.columns:
        merged = merged.with_columns([
            pl.coalesce(['product_id', 'product_id_right']).alias('product_id')
        ]).drop('product_id_right')

    merged = merged.with_columns([
        pl.col('on_hand_qty').fill_null(0.0),
        pl.col('qty_in_cumulative').fill_null(0.0),
        pl.col('qty_out_cumulative').fill_null(0.0),
        pl.col('qty_net_cumulative').fill_null(0.0),
        pl.col('qty_in').fill_null(0.0),
        pl.col('qty_out').fill_null(0.0),
        pl.col('qty_net').fill_null(0.0),
    ]).with_columns([
        (pl.col('on_hand_qty') + pl.col('qty_net')).alias('on_hand_qty'),
        (pl.col('qty_in_cumulative') + pl.col('qty_in')).alias('qty_in_cumulative'),
        (pl.col('qty_out_cumulative') + pl.col('qty_out')).alias('qty_out_cumulative'),
        (pl.col('qty_net_cumulative') + pl.col('qty_net')).alias('qty_net_cumulative'),
    ]).with_columns([
        pl.lit(date.fromisoformat(next_snapshot_date)).alias('snapshot_date'),
    ]).select([
        'snapshot_date', 'product_id', 'on_hand_qty',
        'qty_in_cumulative', 'qty_out_cumulative', 'qty_net_cumulative',
    ])

    return merged


def build_inventory_snapshot(snapshot_date: str) -> pl.DataFrame:
    """Build rolling snapshot for snapshot_date.

    snapshot(D) = baseline + sum(daily_aggregate from baseline_date to D-1)
    """
    snapshot_dt = date.fromisoformat(snapshot_date)
    baseline_date = STOCK_LEDGER_BASELINE_DATE

    if snapshot_dt <= baseline_date:
        return _baseline_as_snapshot_df(snapshot_date)

    # Fast path: previous day's snapshot exists
    prev_date = (snapshot_dt - timedelta(days=1)).isoformat()
    prev_snapshot = read_parquet_or_empty(
        partition_path(AGG_INVENTORY_SNAPSHOT_DAILY_PATH, prev_date),
        INVENTORY_SNAPSHOT_DAILY_SCHEMA,
    )

    if not prev_snapshot.is_empty():
        prev_daily = read_parquet_or_empty(
            partition_path(AGG_INVENTORY_DAILY_PATH, prev_date),
            INVENTORY_DAILY_AGG_SCHEMA,
        )
        return _merge_snapshot_and_daily(prev_snapshot, prev_daily, snapshot_date)

    # Slow path: gap-fill — find nearest snapshot and roll forward
    current = snapshot_dt - timedelta(days=2)
    while current > baseline_date:
        candidate = read_parquet_or_empty(
            partition_path(AGG_INVENTORY_SNAPSHOT_DAILY_PATH, current.isoformat()),
            INVENTORY_SNAPSHOT_DAILY_SCHEMA,
        )
        if not candidate.is_empty():
            # Found nearest snapshot at current
            # snapshot(current) includes moves up to current-1
            # We need to apply daily aggregates from current to snapshot_dt-1
            result = candidate
            d = current
            while d < snapshot_dt:
                daily = read_parquet_or_empty(
                    partition_path(AGG_INVENTORY_DAILY_PATH, d.isoformat()),
                    INVENTORY_DAILY_AGG_SCHEMA,
                )
                result = _merge_snapshot_and_daily(
                    result, daily, (d + timedelta(days=1)).isoformat()
                )
                d += timedelta(days=1)
            return result
        current -= timedelta(days=1)

    # No snapshots at all — build from baseline
    result = _baseline_as_snapshot_df(baseline_date.isoformat())
    d = baseline_date
    while d < snapshot_dt:
        daily = read_parquet_or_empty(
            partition_path(AGG_INVENTORY_DAILY_PATH, d.isoformat()),
            INVENTORY_DAILY_AGG_SCHEMA,
        )
        result = _merge_snapshot_and_daily(result, daily, (d + timedelta(days=1)).isoformat())
        d += timedelta(days=1)
    return result


# ── Convenience wrapper for daily pipeline ───────────────────────────

def build_inventory_aggregates(target_date: str) -> Dict[str, pl.DataFrame]:
    """Build both daily aggregate and next-day snapshot for a target_date.

    Returns {'daily': df, 'snapshot': df} where snapshot is for target_date+1.
    The snapshot is built directly from the in-memory *daily* so that it
    does not need to be persisted to disk first (the write happens in the
    caller / Celery task).
    """
    daily = build_inventory_daily_aggregate(target_date)
    next_date = (date.fromisoformat(target_date) + timedelta(days=1)).isoformat()
    snapshot_dt = date.fromisoformat(next_date)
    baseline_date = STOCK_LEDGER_BASELINE_DATE

    if snapshot_dt <= baseline_date:
        snapshot = _baseline_as_snapshot_df(next_date)
    else:
        prev_date = (snapshot_dt - timedelta(days=1)).isoformat()
        prev_snapshot = read_parquet_or_empty(
            partition_path(AGG_INVENTORY_SNAPSHOT_DAILY_PATH, prev_date),
            INVENTORY_SNAPSHOT_DAILY_SCHEMA,
        )
        if prev_snapshot.is_empty():
            # Build from baseline, rolling forward through any historical dailies on disk
            snapshot = _baseline_as_snapshot_df(baseline_date.isoformat())
            d = baseline_date
            while d < snapshot_dt - timedelta(days=1):
                hist = read_parquet_or_empty(
                    partition_path(AGG_INVENTORY_DAILY_PATH, d.isoformat()),
                    INVENTORY_DAILY_AGG_SCHEMA,
                )
                snapshot = _merge_snapshot_and_daily(
                    snapshot, hist, (d + timedelta(days=1)).isoformat()
                )
                d += timedelta(days=1)
            # Merge with the current in-memory daily
            snapshot = _merge_snapshot_and_daily(snapshot, daily, next_date)
        else:
            snapshot = _merge_snapshot_and_daily(prev_snapshot, daily, next_date)

    return {'daily': daily, 'snapshot': snapshot}
