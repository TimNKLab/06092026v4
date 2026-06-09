
import os
import sys
from datetime import date

# Set DATA_LAKE_ROOT
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

from services.duckdb_connector import query_sales_trends, query_top_products, query_sales_by_principal

def test_sales_parity():
    target_date = date(2025, 2, 10)
    print(f"Testing Sales Metrics for {target_date}...")
    
    # 1. Trends
    trends = query_sales_trends(target_date, target_date)
    print("\nSales Trends:")
    print(trends)
    assert trends['revenue'].iloc[0] == 15000.0
    assert trends['transactions'].iloc[0] == 2
    assert trends['items_sold'].iloc[0] == 7.0
    
    # 2. Top Products
    top_p = query_top_products(target_date, target_date)
    print("\nTop Products:")
    print(top_p)
    assert top_p.iloc[0]['product_name'] == 'Product 102'
    assert top_p.iloc[0]['total_unit_price'] == 10000.0
    assert top_p.iloc[1]['product_name'] == 'Product 101'
    assert top_p.iloc[1]['total_unit_price'] == 5000.0
    
    # 3. By Principal
    by_princ = query_sales_by_principal(target_date, target_date)
    print("\nBy Principal:")
    print(by_princ)
    # Brand Y has Product 102 (10000), Brand X has Product 101 (5000)
    assert by_princ.iloc[0]['principal'] == 'Brand Y'
    assert by_princ.iloc[0]['revenue'] == 10000.0
    assert by_princ.iloc[1]['principal'] == 'Brand X'
    assert by_princ.iloc[1]['revenue'] == 5000.0
    
    print("\n✅ Sales Parity Test PASSED for 2025-02-10")

if __name__ == "__main__":
    try:
        test_sales_parity()
    except Exception as e:
        print(f"\n❌ Sales Parity Test FAILED: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
