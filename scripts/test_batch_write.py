#!/usr/bin/env python3
import os, sys
os.environ.setdefault('DATA_LAKE_ROOT', './data-lake')
os.environ.setdefault('ETL_LOG_DIR', './logs')
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import polars as pl
from etl.load.star_schema import update_agg_inventory_snapshot_daily

for i in range(11, 21):
    d_str = f'2025-03-{i:02d}'
    df = pl.DataFrame({'snapshot_date': [d_str], 'product_id': [1], 'on_hand_qty': [10.0], 'qty_in_cumulative': [0.0], 'qty_out_cumulative': [0.0], 'qty_net_cumulative': [0.0]})
    path = update_agg_inventory_snapshot_daily(df, d_str)
    print(f'Wrote {d_str} -> {path} exists={os.path.isfile(path)}')

print('--- glob ---')
import glob
files = glob.glob('./data-lake/star-schema/agg_inventory_snapshot_daily/**/*.parquet', recursive=True)
print(f'count={len(files)}')
for f in sorted(files):
    print(f)
