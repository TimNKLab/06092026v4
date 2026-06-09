#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
os.environ.setdefault('DATA_LAKE_ROOT', os.path.abspath('data-lake'))

from services.duckdb_connector import get_duckdb_connection

conn = get_duckdb_connection()
views = ['fact_sales', 'fact_purchase_orders', 'fact_purchase_order_lines', 'fact_purchases', 'dim_partners']
for v in views:
    try:
        conn.execute(f"SELECT * FROM {v} LIMIT 1")
        print(f"OK: {v}")
    except Exception as e:
        print(f"FAIL: {v} -> {e}")
conn.close()
