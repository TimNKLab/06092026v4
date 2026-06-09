
import os
import sys
import logging

# Set DATA_LAKE_ROOT
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')
sys.path.append(os.getcwd())

def test_imports():
    print("--- 🛡️ Starting Structural Integrity Test ---")
    
    components = [
        ('etl.tasks', ['get_task', 'TASK_REGISTRY']),
        ('etl.extract.pos', ['extract_pos_order_lines_impl']),
        ('etl.extract.invoices', ['extract_sales_invoice_lines_impl', 'extract_purchase_invoice_lines_impl']),
        ('etl.extract.inventory_moves', ['extract_inventory_moves_impl']),
        ('etl.extract.stock_quants', ['extract_stock_quants_impl']),
        ('etl.transform.pos', ['clean_pos_data']),
        ('etl.transform.invoices', ['clean_sales_invoice_lines', 'clean_purchase_invoice_lines']),
        ('etl.transform.inventory', ['clean_stock_quants', 'clean_inventory_moves']),
        ('etl.load.star_schema', ['update_fact_sales_pos', 'update_fact_invoice_sales', 'update_fact_purchases', 'update_fact_inventory_moves', 'update_fact_stock_on_hand_snapshot']),
        ('etl.core.profit_calculator', ['build_product_cost_events', 'build_product_cost_latest_daily', 'build_sales_lines_profit', 'build_profit_aggregates', 'build_sales_aggregates']),
    ]
    
    all_passed = True
    for module_name, functions in components:
        try:
            print(f"Testing module: {module_name}...", end=" ")
            module = __import__(module_name, fromlist=functions)
            for func_name in functions:
                if not hasattr(module, func_name):
                    print(f"\n  ❌ Error: {module_name} missing {func_name}")
                    all_passed = False
                else:
                    pass
            print("✅")
        except Exception as e:
            print(f"\n  ❌ Failed to import {module_name}: {e}")
            all_passed = False
            
    # Test Task Registry Mapping
    if all_passed:
        print("\nTesting TASK_REGISTRY mapping...")
        from etl.tasks import TASK_REGISTRY
        expected_tasks = [
            'save_raw_data', 'clean_pos_data', 'update_star_schema',
            'update_product_cost_events', 'update_sales_aggregates'
        ]
        for task in expected_tasks:
            if task not in TASK_REGISTRY:
                print(f"  ❌ Task '{task}' not in registry")
                all_passed = False
            else:
                print(f"  - Task '{task}': ✅")

    if all_passed:
        print("\n--- 🎉 ALL STRUCTURAL TESTS PASSED! ---")
    else:
        print("\n--- 💥 STRUCTURAL TESTS FAILED! ---")
        sys.exit(1)

if __name__ == "__main__":
    test_imports()
