
import os
import sys
import sqlite3
import time
import signal
import multiprocessing
import polars as pl
from datetime import datetime
from pathlib import Path

# --- Configuration & Setup ---
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')
sys.path.append(os.getcwd())

from scheduler.main import process_queue
from etl.config import STAR_SCHEMA_PATH

def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] 🛠️ {msg}")

def simulate_crash_worker(queue_db):
    """Worker process that starts a task and then gets killed."""
    # We'll use a real task but simulate a long wait
    import scheduler.main
    scheduler.main.QUEUE_DB = Path(queue_db).resolve()
    
    from unittest.mock import patch
    # Mocking refresh_dimensions to take some time so we can kill it
    with patch('etl.extract.dimensions.refresh_dimensions_incremental') as mock_dim:
        def slow_task(*args, **kwargs):
            log("Worker: Starting task (will take 5s)...")
            time.sleep(5)
            return True
        mock_dim.side_effect = slow_task
        
        process_queue()

def test_failure_recovery_4_5():
    log("--- STARTING TASK 4.5: FAILURE RECOVERY TEST ---")
    
    queue_db = 'data-lake/admin/etl_queue.sqlite'
    conn = sqlite3.connect(queue_db)
    conn.execute("DELETE FROM queue") # Clear previous
    
    # 1. Enqueue a task
    log("1. Enqueueing long-running task...")
    conn.execute("INSERT INTO queue (task_type, target_date, status) VALUES ('refresh_dimensions', '2026-06-03', 'pending')")
    conn.commit()
    conn.close()
    
    # 2. Start worker in a separate process
    p = multiprocessing.Process(target=simulate_crash_worker, args=(queue_db,))
    p.start()
    
    # Give it time to pick up the task and mark it 'running'
    time.sleep(2)
    
    conn = sqlite3.connect(queue_db)
    status = conn.execute("SELECT status FROM queue LIMIT 1").fetchone()[0]
    log(f"2. Current Task Status: {status}")
    
    if status == 'running':
        log("💥 CRASH: Killing process mid-task!")
        p.terminate() # SIGTERM
        p.join()
    else:
        log("❌ FAILED: Task not running as expected.")
        p.terminate()
        return False

    # 3. Check for corruption or locks
    log("3. System Recovery: Checking if SQLite is still accessible...")
    try:
        conn.execute("UPDATE queue SET status = 'failed' WHERE status = 'running'")
        conn.commit()
        log("✅ Recovery: Successfully marked orphaned 'running' task as 'failed'.")
    except Exception as e:
        log(f"❌ Recovery: Failed to update queue: {e}")
        return False
    
    # 4. Re-run task
    log("4. Rerunning task...")
    from unittest.mock import patch
    with patch('etl.extract.dimensions.refresh_dimensions_incremental') as mock_dim:
        mock_dim.return_value = True
        import scheduler.main
        scheduler.main.QUEUE_DB = Path(queue_db).resolve()
        
        # Reset to pending to rerun
        conn.execute("UPDATE queue SET status = 'pending'")
        conn.commit()
        
        process_queue()
        
    final_status = conn.execute("SELECT status FROM queue LIMIT 1").fetchone()[0]
    log(f"5. Final Status after rerun: {final_status}")
    
    if final_status == 'completed':
        log("✅ Task 4.5 PASSED: System recovered and task completed successfully.")
        return True
    else:
        log(f"❌ Task 4.5 FAILED: Final status is {final_status}")
        return False

if __name__ == "__main__":
    test_failure_recovery_4_5()
