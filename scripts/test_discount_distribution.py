#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
os.environ.setdefault('DATA_LAKE_ROOT', os.path.abspath('data-lake'))

from services.duckdb_connector import get_duckdb_connection

conn = get_duckdb_connection()
rows = conn.execute("""
    SELECT 
        COUNT(*) AS total_lines,
        COUNT(CASE WHEN discount_amount > 0 THEN 1 END) AS discounted_lines,
        ROUND(COUNT(CASE WHEN discount_amount > 0 THEN 1 END) * 100.0 / COUNT(*), 2) AS pct_discounted,
        SUM(CASE WHEN discount_amount > 0 THEN discount_amount ELSE 0 END) AS total_discount_amount
    FROM fact_sales
    WHERE date >= '2025-02-10' AND date <= '2025-02-16'
""").fetchall()
print("Overall discount stats:", rows)

rows = conn.execute("""
    SELECT 
        product_id,
        COUNT(CASE WHEN discount_amount > 0 THEN 1 END) AS disc_lines,
        COUNT(*) AS total_lines,
        SUM(CASE WHEN discount_amount > 0 THEN quantity ELSE 0 END) AS disc_qty,
        SUM(CASE WHEN discount_amount = 0 THEN quantity ELSE 0 END) AS normal_qty
    FROM fact_sales
    WHERE date >= '2025-02-10' AND date <= '2025-02-16'
    GROUP BY product_id
    HAVING disc_lines >= 5 AND total_lines - disc_lines >= 5
    ORDER BY disc_qty DESC
    LIMIT 10
""").fetchall()
for r in rows:
    print(r)
conn.close()
