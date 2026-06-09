#!/usr/bin/env python3
"""Quick test for market basket query."""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
os.environ.setdefault('DATA_LAKE_ROOT', os.path.abspath('data-lake'))

from services.duckdb_connector import query_market_basket_pairs
from datetime import date

df = query_market_basket_pairs(date(2025, 2, 10), date(2025, 2, 16), top_n=100, limit=20)
print(df.to_string(index=False))
