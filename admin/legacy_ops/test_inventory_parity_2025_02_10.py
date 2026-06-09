
import os
import sys
from datetime import date

# Set DATA_LAKE_ROOT
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

from services.duckdb_connector import query_inventory_snapshot
from services.inventory_metrics import get_inventory_costs

def test_inventory_parity():
    target_date = date(2025, 2, 10)
    print(f"Testing Inventory Metrics for {target_date}...")
    
    # 1. Snapshot
    snapshot = query_inventory_snapshot(target_date)
    print("\nInventory Snapshot:")
    print(snapshot)
    
    assert len(snapshot) == 2
    p101_qty = snapshot[snapshot['product_id'] == 101]['qty_on_hand'].iloc[0]
    p102_qty = snapshot[snapshot['product_id'] == 102]['qty_on_hand'].iloc[0]
    assert p101_qty == 500.0
    assert p102_qty == 1000.0
    
    # 2. Costs
    costs = get_inventory_costs(target_date)
    print("\nInventory Costs:")
    print(costs)
    
    # Calculate Valuation
    valuation_df = snapshot.merge(costs, on='product_id', how='left')
    valuation_df['total_value'] = valuation_df['qty_on_hand'] * valuation_df['cost_unit_tax_in']
    total_val = valuation_df['total_value'].sum()
    
    print("\nValuation Details:")
    print(valuation_df)
    print(f"Total Valuation: {total_val}")
    
    # Expected: 500*800 + 1000*400 = 400,000 + 400,000 = 800,000
    assert total_val == 800000.0
    
    print("\n✅ Inventory Parity Test PASSED for 2025-02-10")

if __name__ == "__main__":
    try:
        test_inventory_parity()
    except Exception as e:
        print(f"\n❌ Inventory Parity Test FAILED: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
