
import os
import sys
from datetime import date

# Set DATA_LAKE_ROOT
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

from services.duckdb_connector import query_profit_summary

def test_profit_parity():
    target_date = date(2025, 2, 10)
    print(f"Testing Profit Summary for {target_date}...")
    
    result = query_profit_summary(target_date, target_date)
    print("\nProfit Summary Result:")
    print(result)
    
    # Expected: 
    # Rev: 15000
    # COGS: 4800
    # GP: 10200
    # Margin: 10200/15000 * 100 = 68%
    
    assert result['revenue'] == 15000.0
    assert result['cogs'] == 4800.0
    assert result['gross_profit'] == 10200.0
    assert result['gross_margin_pct'] == 68.0
    assert result['transactions'] == 2
    
    print("\n✅ Profit Parity Test PASSED for 2025-02-10")

if __name__ == "__main__":
    try:
        test_profit_parity()
    except Exception as e:
        print(f"\n❌ Profit Parity Test FAILED: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
