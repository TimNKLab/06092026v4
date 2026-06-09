#!/usr/bin/env python3
import os, sys
os.environ.setdefault('DATA_LAKE_ROOT', './data-lake')
os.environ.setdefault('ETL_LOG_DIR', './logs')
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import polars as pl
from etl.load.star_schema import update_agg_inventory_snapshot_daily

df = pl.DataFrame({'snapshot_date': ['2025-03-11'], 'product_id': [1], 'on_hand_qty': [10.0], 'qty_in_cumulative': [0.0], 'qty_out_cumulative': [0.0], 'qty_net_cumulative': [0.0]})
path = update_agg_inventory_snapshot_daily(df, '2025-03-11')
print('written:', path)
print('exists:', os.path.isfile(path))
