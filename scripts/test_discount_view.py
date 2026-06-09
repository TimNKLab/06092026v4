#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
os.environ.setdefault('DATA_LAKE_ROOT', os.path.abspath('data-lake'))

from services.duckdb_connector import get_duckdb_connection
from datetime import date

conn = get_duckdb_connection()
rows = conn.execute("""
    SELECT date, COUNT(*) AS cnt, SUM(discount_amount) AS total_discount, AVG(discount_amount) AS avg_discount
    FROM fact_sales
    WHERE date >= '2025-02-10' AND date <= '2025-02-16'
    GROUP BY date ORDER BY date
""").fetchall()
for r in rows:
    print(r)
conn.close()
