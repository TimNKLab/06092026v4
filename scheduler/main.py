import time
import schedule
import sqlite3
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path
import sys
import os


# Add parent directory to path so it can find `etl` module
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# Set DATA_LAKE_ROOT BEFORE anything else
if not os.environ.get('DATA_LAKE_ROOT'):
    os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

from etl.config import DATA_LAKE_ROOT
from etl.tasks import get_task  # used by refresh_dimensions / refresh_dim_partners handlers

# Set up logging to the data lake
DATA_LAKE_PATH = Path(DATA_LAKE_ROOT).resolve()
ADMIN_DIR = DATA_LAKE_PATH / "admin"
LOG_DIR = ADMIN_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

log_file = LOG_DIR / f"scheduler_{datetime.now().strftime('%Y%m')}.log"
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

QUEUE_DB = ADMIN_DIR / "etl_queue.sqlite"
STATE_FILE = ADMIN_DIR / "etl_state.json"


def ensure_queue_schema():
    """Ensure the Streamlit/Scheduler IPC queue DB and table exist.

    Streamlit normally creates this via `admin.core.init_admin_directories()`,
    but the scheduler can start first after a rebuild/restart. Without this
    guard, an empty SQLite file causes repeated `no such table: queue` errors.
    """
    ADMIN_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(QUEUE_DB) as conn:
        conn.execute('''
            CREATE TABLE IF NOT EXISTS queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_type TEXT NOT NULL,
                target_date TEXT,
                status TEXT DEFAULT 'pending',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        conn.commit()


def write_state(status: str):
    """Write the current state to JSON so Streamlit can read it."""
    state = {
        "last_run_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "last_status": status
    }
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)

def run_full_daily_pipeline(target_date: str):
    """Run the COMPLETE daily ETL for one date.

    Delegates to ``etl.core.full_sync.sync_one_day`` so the automated daily run
    materializes the SAME datasets and aggregates as the Streamlit "Full Odoo
    Range Sync" — single source of truth, no logic duplication.

    This now also covers what the old inline implementation MISSED:
      - Executive revenue: fact_pos_orders, fact_sale_orders, agg_executive_revenue_daily
      - Vendor: fact_purchases, fact_purchase_orders/lines, agg_vendor_company_daily
      - Inventory aggregates: agg_inventory_daily, agg_inventory_snapshot_daily (Super-Inventory fast-path)
    """
    from etl.core.full_sync import sync_one_day

    logger.info(f"🚀 STARTING FULL DAILY PIPELINE FOR: {target_date}")
    result = sync_one_day(target_date, refresh_dimensions=True)
    logger.info(f"✅ FULL DAILY PIPELINE COMPLETED FOR: {target_date}")
    return result


def run_backfill_pipeline(start_date: str, end_date: str):
    """Run the full daily pipeline for each date in the range.

    Delegates to ``etl.core.full_sync.run_full_range_sync`` which processes dates
    sequentially (so rolling inventory/cost snapshots build chronologically),
    refreshes dimensions once up front, and isolates per-day failures.
    """
    from etl.core.full_sync import run_full_range_sync

    logger.info(f"--- Backfill range: {start_date} → {end_date} ---")
    summary = run_full_range_sync(
        start_date, end_date, refresh_dimensions_first=True
    )
    logger.info(f"--- Backfill range complete: {start_date} → {end_date} ---")
    return summary


def _parse_date_or_range(target_date: str):
    """Parse Admin target_date string as either single date or 'start to end'."""
    if ' to ' in target_date:
        start_str, end_str = target_date.split(' to ', 1)
    else:
        start_str = end_str = target_date
    start_dt = datetime.strptime(start_str.strip(), '%Y-%m-%d').date()
    end_dt = datetime.strptime(end_str.strip(), '%Y-%m-%d').date()
    if start_dt > end_dt:
        start_dt, end_dt = end_dt, start_dt
    return start_dt, end_dt


def run_vendor_company_aggregate_pipeline(start_date: str, end_date: str = None):
    """Build agg_vendor_company_daily for a single date or date range."""
    from etl.core.vendor_aggregator import build_vendor_company_daily_aggregate
    from etl.load.star_schema import update_agg_vendor_company_daily

    if end_date is None:
        start_dt, end_dt = _parse_date_or_range(start_date)
    else:
        start_dt = datetime.strptime(start_date, '%Y-%m-%d').date()
        end_dt = datetime.strptime(end_date, '%Y-%m-%d').date()
        if start_dt > end_dt:
            start_dt, end_dt = end_dt, start_dt

    total_days = (end_dt - start_dt).days + 1
    for i in range(total_days):
        d = (start_dt + timedelta(days=i)).isoformat()
        logger.info(f"--- Vendor Aggregate: Processing {d} ({i+1}/{total_days}) ---")
        df = build_vendor_company_daily_aggregate(d)
        output = update_agg_vendor_company_daily(df, d)
        logger.info(f"Vendor aggregate written for {d}: {output}")


def process_queue():
    """Polls the SQLite database for pending tasks and executes them."""
    try:
        ensure_queue_schema()
        with sqlite3.connect(QUEUE_DB) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("SELECT * FROM queue WHERE status = 'pending' ORDER BY created_at ASC LIMIT 1")
            row = cursor.fetchone()
            
            if row:
                task_id = row['id']
                task_type = row['task_type']
                target_date = row['target_date']
                
                # Mark as running
                conn.execute("UPDATE queue SET status = 'running' WHERE id = ?", (task_id,))
                conn.commit()
                write_state("running")
                
                logger.info(f"Picked up task {task_id}: {task_type} for {target_date}")
                
                try:
                    if task_type == 'daily_pipeline':
                        run_full_daily_pipeline(target_date)
                    elif task_type == 'refresh_dimensions':
                        get_task('refresh_dimensions')(['products', 'locations', 'uoms', 'partners', 'users', 'companies', 'lots'])
                    elif task_type == 'refresh_dim_partners':
                        get_task('refresh_dimensions')(['partners'])
                    elif task_type == 'vendor_company_aggregate':
                        run_vendor_company_aggregate_pipeline(target_date)
                    elif task_type == 'full_odoo_range_sync':
                        from etl.core.full_sync import run_full_range_sync_from_target
                        result = run_full_range_sync_from_target(
                            target_date,
                            refresh_dimensions_first=True,
                            continue_on_error=False,
                        )
                        if result.get('status') != 'success':
                            raise RuntimeError(f"Full Odoo range sync failed: {result}")
                    elif task_type == 'backfill_history':
                        if ' to ' in target_date:
                            start_str, end_str = target_date.split(' to ')
                            run_backfill_pipeline(start_str, end_str)
                        else:
                            run_full_daily_pipeline(target_date)
                    else:
                        logger.warning(f"Unknown task type: {task_type}")
                        
                    # Mark as completed
                    conn.execute("UPDATE queue SET status = 'completed' WHERE id = ?", (task_id,))
                    conn.commit()
                    write_state("success")
                    
                except Exception as e:
                    logger.error(f"Task {task_id} failed: {e}")
                    conn.execute("UPDATE queue SET status = 'failed' WHERE id = ?", (task_id,))
                    conn.commit()
                    write_state("failed")
                    
    except Exception as e:
        logger.error(f"Queue processing error: {e}")

# =====================================================================
# Main Loop (The Daemon)
# =====================================================================
if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description='NKDash ETL Scheduler')
    parser.add_argument('--backfill', nargs=2, help='Run backfill for a date range (YYYY-MM-DD YYYY-MM-DD)')
    parser.add_argument('--run-today', action='store_true', help='Run full pipeline for today immediately')
    args, unknown = parser.parse_known_args()

    if args.backfill:
        start_date, end_date = args.backfill
        logger.info(f"CLI: Starting backfill from {start_date} to {end_date}")
        run_backfill_pipeline(start_date, end_date)
        sys.exit(0)
    
    if args.run_today:
        today = datetime.now().strftime("%Y-%m-%d")
        logger.info(f"CLI: Starting immediate run for {today}")
        run_full_daily_pipeline(today)
        sys.exit(0)

    ensure_queue_schema()
    logger.info("ETL Scheduler Daemon Started.")
    
    # 1. Scheduled Background Jobs (Every night at 02:00)
    schedule.every().day.at("02:00").do(
        lambda: run_full_daily_pipeline(datetime.now().strftime("%Y-%m-%d"))
    )
    
    # 2. Polling Loop (Checks Streamlit UI Queue every 10 seconds)
    while True:
        process_queue()
        schedule.run_pending()
        time.sleep(10)
