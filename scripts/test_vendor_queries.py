#!/usr/bin/env python3
"""Test vendor performance queries with real data."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(__file__), '..', '.env'))

from services.duckdb_connector import (
    query_vendor_performance_summary,
    query_vendor_lead_time,
    query_vendor_cost_trend,
)
from datetime import date

start = date(2025, 2, 10)
end = date(2025, 2, 16)

print("Vendor Performance Summary")
print("=" * 60)
df = query_vendor_performance_summary(start, end, limit=20)
print(df.to_string(index=False))
print(f"\nRows: {len(df)}\n")

print("Vendor Lead Time")
print("=" * 60)
df2 = query_vendor_lead_time(start, end, limit=20)
print(df2.to_string(index=False))
print(f"\nRows: {len(df2)}\n")

print("Vendor Cost Trend")
print("=" * 60)
df3 = query_vendor_cost_trend(start, end, limit=20)
print(df3.to_string(index=False))
print(f"\nRows: {len(df3)}\n")
