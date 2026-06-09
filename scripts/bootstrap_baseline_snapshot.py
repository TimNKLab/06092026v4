#!/usr/bin/env python3
"""Generate baseline snapshot Parquet from reconcile stocks.csv."""
import os
import sys

os.environ.setdefault('DATA_LAKE_ROOT', './data-lake')
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from etl.core.inventory_aggregator import _baseline_as_snapshot_df
from etl.load.star_schema import update_agg_inventory_snapshot_daily


def main():
    snapshot_date = '2025-02-10'
    print(f"[BOOTSTRAP] Generating baseline snapshot for {snapshot_date}...")
    df = _baseline_as_snapshot_df(snapshot_date)
    print(f"[BOOTSTRAP] Rows: {len(df)}")
    path = update_agg_inventory_snapshot_daily(df, snapshot_date)
    print(f"[BOOTSTRAP] Persisted to: {path}")


if __name__ == '__main__':
    main()
