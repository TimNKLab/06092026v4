
import os
import sys
import time
import psutil
import polars as pl
from datetime import date, timedelta

# Set DATA_LAKE_ROOT
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

from etl.tasks import get_task
from etl.config import STAR_SCHEMA_PATH, RAW_PATH
from etl.io_parquet import atomic_write_parquet

def get_memory_usage():
    process = psutil.Process(os.getpid())
    return process.memory_info().rss / (1024 * 1024) # MB

def run_stress_test(days=30):
    start_date = date(2025, 2, 10)
    print(f"🚀 Starting 4.2 Stress Test for {days} days...")
    print(f"Initial Memory: {get_memory_usage():.2f} MB")
    
    max_mem = 0
    
    for i in range(days):
        current_date = start_date + timedelta(days=i)
        ds = current_date.isoformat()
        
        # 1. Mock Extraction
        raw_pos = {
            'target_date': ds,
            'lines': [
                {'order_id': 20000+i, 'order_ref': f'POS/{ds}/001', 'product_id': 101, 'qty': 10, 'price_subtotal_incl': 10000, 'discount_amount': 0, 'order_date': f'{ds} 10:00:00'},
                {'order_id': 20001+i, 'order_ref': f'POS/{ds}/002', 'product_id': 102, 'qty': 5, 'price_subtotal_incl': 25000, 'discount_amount': 0, 'order_date': f'{ds} 11:30:00'},
            ]
        }
        raw_pos_path = get_task('save_raw_data')(raw_pos)
        
        # 2. Transform (Clean)
        clean_pos_path = get_task('clean_pos_data')(raw_pos_path, ds)
        
        # 3. Load (Star Schema)
        fact_pos_path = get_task('update_star_schema')(pl.read_parquet(clean_pos_path), ds)
        
        # 4. Aggregates (Sales)
        # Using build_sales_aggregates from profit_calculator as it's the core logic
        from etl.core.profit_calculator import build_sales_aggregates
        daily, by_prod, by_principal = build_sales_aggregates(ds)
        
        # Manual persistence (simulating the load task)
        get_task('update_sales_aggregates')(ds) # Wait, build_sales_aggregates in calculator doesn't write.
        # Let's just use the calculator and write manually to simulate the load stage memory pressure
        year, month, day = ds.split('-')
        for df, name in [(daily, 'agg_sales_daily'), (by_prod, 'agg_sales_daily_by_product'), (by_principal, 'agg_sales_daily_by_principal')]:
            p = os.path.join(STAR_SCHEMA_PATH, name, f'year={year}', f'month={month}', f'day={day}')
            os.makedirs(p, exist_ok=True)
            atomic_write_parquet(df, os.path.join(p, f"{name}_{ds}.parquet"))

        # 5. Profit ETL
        get_task('update_product_cost_events')(ds)
        get_task('update_product_cost_latest_daily')(ds)
        # To actually write them like the pipeline does:
        from etl.core.profit_calculator import build_product_cost_events, build_product_cost_latest_daily, build_sales_lines_profit, build_profit_aggregates
        from etl.core.schema import write_partitioned
        
        c_events = build_product_cost_events(ds)
        write_partitioned(c_events, os.path.join(STAR_SCHEMA_PATH, 'fact_product_cost_events'), ds, 'fact_product_cost_events')
        
        c_latest = build_product_cost_latest_daily(ds)
        write_partitioned(c_latest, os.path.join(STAR_SCHEMA_PATH, 'fact_product_cost_latest_daily'), ds, 'fact_product_cost_latest_daily')
        
        p_lines = build_sales_lines_profit(ds)
        write_partitioned(p_lines, os.path.join(STAR_SCHEMA_PATH, 'fact_sales_lines_profit'), ds, 'fact_sales_lines_profit')
        
        d_p, m_p = build_profit_aggregates(p_lines)
        write_partitioned(d_p, os.path.join(STAR_SCHEMA_PATH, 'agg_profit_daily'), ds, 'agg_profit_daily')
        
        # Memory Check
        curr_mem = get_memory_usage()
        max_mem = max(max_mem, curr_mem)
        if (i+1) % 5 == 0:
            print(f"Day {i+1}/{days} ({ds}) complete. Current Mem: {curr_mem:.2f} MB, Max: {max_mem:.2f} MB")

    print(f"\n✅ Stress Test Completed.")
    print(f"Final Max Memory: {max_mem:.2f} MB")
    
    if max_mem < 2048:
        print("🎉 SUCCESS: Peak memory within 2GB budget.")
    else:
        print("⚠️ WARNING: Peak memory exceeded 2GB budget.")

if __name__ == "__main__":
    run_stress_test(30)
