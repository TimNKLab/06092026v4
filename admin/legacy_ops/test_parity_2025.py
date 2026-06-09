
import os
from datetime import date

# Set DATA_LAKE_ROOT BEFORE importing services
os.environ['DATA_LAKE_ROOT'] = os.path.abspath('data-lake')

from services.duckdb_connector import query_revenue_comparison

target_date = date(2025, 2, 10)
print(f"Testing parity for date: {target_date}")

try:
    result = query_revenue_comparison(target_date, target_date)
    print("Result for 2025-02-10:")
    print(result)
except Exception as e:
    print(f"Error querying data: {e}")
