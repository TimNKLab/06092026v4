
import os
import sys
import polars as pl
from datetime import date

# Set DATA_LAKE_ROOT
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

from etl.tasks import get_task
from etl.config import STAR_SCHEMA_PATH, RAW_PATH, RAW_PURCHASES_PATH
from etl.io_parquet import atomic_write_parquet

def populate_mock_data():
    target_date = "2025-02-10"
    print(f"Populating mock data for {target_date}...")

    # 0. Create DIM PRODUCTS
    dim_products = pl.DataFrame({
        'product_id': [101, 102, 999],
        'product_name': ['Product 101', 'Product 102', 'Discount Item'],
        'product_category': ['Category A', 'Category B', 'Adjustment'],
        'product_brand': ['Brand X', 'Brand Y', 'None']
    })
    os.makedirs(STAR_SCHEMA_PATH, exist_ok=True)
    dim_products.write_parquet(os.path.join(STAR_SCHEMA_PATH, 'dim_products.parquet'))

    # 1. POS Data
    raw_pos = {
        'target_date': target_date,
        'lines': [
            {'order_id': 10001, 'order_ref': 'POS/2025/02/10/001', 'product_id': 101, 'qty': 5, 'price_subtotal_incl': 5000, 'discount_amount': 0, 'order_date': '2025-02-10 10:00:00'},
            {'order_id': 10002, 'order_ref': 'POS/2025/02/10/002', 'product_id': 102, 'qty': 2, 'price_subtotal_incl': 10000, 'discount_amount': 0, 'order_date': '2025-02-10 11:30:00'},
        ]
    }
    raw_pos_path = get_task('save_raw_data')(raw_pos)
    clean_pos_path = get_task('clean_pos_data')(raw_pos_path, target_date)
    fact_pos_path = get_task('update_star_schema')(pl.read_parquet(clean_pos_path), target_date)

    # 2. Purchase Data (Move ID 102886)
    raw_purchases = {
        'target_date': target_date,
        'lines': [
            {'move_id': 102886, 'move_name': 'BILL/2025/02/001', 'vendor_id': 501, 'vendor_name': 'Vendor A', 'purchase_order_id': 1001, 'purchase_order_name': 'PO/001', 'move_line_id': 1, 'product_id': 101, 'price_unit': 1000.0, 'quantity': 50.0, 'tax_id': 5, 'tax_ids_json': '[]', 'move_date': target_date},
            {'move_id': 102886, 'move_name': 'BILL/2025/02/001', 'vendor_id': 501, 'vendor_name': 'Vendor A', 'purchase_order_id': 1001, 'purchase_order_name': 'PO/001', 'move_line_id': 2, 'product_id': 102, 'price_unit': 500.0, 'quantity': 100.0, 'tax_id': 5, 'tax_ids_json': '[]', 'move_date': target_date},
            {'move_id': 102886, 'move_name': 'BILL/2025/02/001', 'vendor_id': 501, 'vendor_name': 'Vendor A', 'purchase_order_id': 1001, 'purchase_order_name': 'PO/001', 'move_line_id': 3, 'product_id': 999, 'price_unit': -20000.0, 'quantity': 1.0, 'tax_id': 5, 'tax_ids_json': '[]', 'move_date': target_date},
        ]
    }
    raw_pur_path = get_task('save_raw_purchase_invoice_lines')(raw_purchases)
    clean_pur_path = get_task('clean_purchase_invoice_lines')(raw_pur_path, target_date)
    get_task('update_purchase_star_schema')(pl.read_parquet(clean_pur_path), target_date)
    
    # 3. Aggregates
    print("Running Sales Aggregates...")
    from etl.core.profit_calculator import build_sales_aggregates
    daily, by_prod, by_principal = build_sales_aggregates(target_date)
    
    # Manual write for aggregates since tasks were conceptually separate
    year, month, day = target_date.split('-')
    
    agg_daily_path = os.path.join(STAR_SCHEMA_PATH, 'agg_sales_daily', f'year={year}', f'month={month}', f'day={day}')
    os.makedirs(agg_daily_path, exist_ok=True)
    atomic_write_parquet(daily, os.path.join(agg_daily_path, f'agg_sales_daily_{target_date}.parquet'))
    
    agg_prod_path = os.path.join(STAR_SCHEMA_PATH, 'agg_sales_daily_by_product', f'year={year}', f'month={month}', f'day={day}')
    os.makedirs(agg_prod_path, exist_ok=True)
    atomic_write_parquet(by_prod, os.path.join(agg_prod_path, f'agg_sales_daily_by_product_{target_date}.parquet'))

    agg_princ_path = os.path.join(STAR_SCHEMA_PATH, 'agg_sales_daily_by_principal', f'year={year}', f'month={month}', f'day={day}')
    os.makedirs(agg_princ_path, exist_ok=True)
    atomic_write_parquet(by_principal, os.path.join(agg_princ_path, f'agg_sales_daily_by_principal_{target_date}.parquet'))

    # 4. Inventory Data (Stock Quants)
    print("Running Inventory Mock Data...")
    raw_quants = {
        'target_date': target_date,
        'lines': [
            {'quant_id': 1, 'product_id': 101, 'location_id': 12, 'lot_id': None, 'company_id': 1, 'quantity': 500.0, 'reserved_quantity': 10.0, 'owner_id': None, 'snapshot_date': target_date},
            {'quant_id': 2, 'product_id': 102, 'location_id': 12, 'lot_id': None, 'company_id': 1, 'quantity': 1000.0, 'reserved_quantity': 0.0, 'owner_id': None, 'snapshot_date': target_date},
        ]
    }
    raw_q_path = get_task('save_raw_stock_quants')(raw_quants)
    clean_q_path = get_task('clean_stock_quants')(raw_q_path, target_date)
    get_task('update_stock_quants_star_schema')(pl.read_parquet(clean_q_path), target_date)

    print("✅ Mock data for 2025-02-10 created successfully.")

    # 4. Profit ETL
    print("Running Profit ETL...")
    from etl.core.profit_calculator import build_product_cost_events, build_product_cost_latest_daily, build_sales_lines_profit, build_profit_aggregates
    
    # 4.1 Cost Events
    cost_events = build_product_cost_events(target_date)
    print("Cost Events shape:", cost_events.shape)
    print(cost_events)
    get_task('update_product_cost_events')(target_date) # This task name in registry is actually build_product_cost_events? 
    # Wait, the registry maps 'update_product_cost_events' to profit_calculator.build_product_cost_events.
    # But it doesn't write to parquet! I need to write it.
    
    from etl.core.schema import write_partitioned
    write_partitioned(cost_events, os.path.join(STAR_SCHEMA_PATH, 'fact_product_cost_events'), target_date, 'fact_product_cost_events')
    
    # 4.2 Latest Daily Cost
    # Since it's the first day in our mock, we can just use the events
    latest_cost = build_product_cost_latest_daily(target_date)
    write_partitioned(latest_cost, os.path.join(STAR_SCHEMA_PATH, 'fact_product_cost_latest_daily'), target_date, 'fact_product_cost_latest_daily')
    
    # 4.3 Sales Lines Profit
    from etl.core.profit_calculator import _unified_costs
    u_costs = _unified_costs(target_date)
    print("Unified Costs shape:", u_costs.shape)
    print(u_costs)
    
    profit_lines = build_sales_lines_profit(target_date)
    print("Profit Lines shape:", profit_lines.shape)
    print(profit_lines)
    write_partitioned(profit_lines, os.path.join(STAR_SCHEMA_PATH, 'fact_sales_lines_profit'), target_date, 'fact_sales_lines_profit')
    
    # 4.4 Profit Aggregates
    daily_profit, prod_profit = build_profit_aggregates(profit_lines)
    write_partitioned(daily_profit, os.path.join(STAR_SCHEMA_PATH, 'agg_profit_daily'), target_date, 'agg_profit_daily')
    write_partitioned(prod_profit, os.path.join(STAR_SCHEMA_PATH, 'agg_profit_daily_by_product'), target_date, 'agg_profit_daily_by_product')

    print("✅ Profit ETL for 2025-02-10 completed successfully.")

if __name__ == "__main__":
    populate_mock_data()
