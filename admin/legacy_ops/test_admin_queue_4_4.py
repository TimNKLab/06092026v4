
import os
import sys
import sqlite3
import time
import subprocess
from datetime import datetime
from pathlib import Path

def trigger_admin_job():
    # Set DATA_LAKE_ROOT
    os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')
    
    print("--- 🏁 Admin Queue Test (4.4) ---")
    
    # 1. Ensure Queue Table exists
    queue_db = 'data-lake/admin/etl_queue.sqlite'
    conn = sqlite3.connect(queue_db)
    conn.execute('CREATE TABLE IF NOT EXISTS queue (id INTEGER PRIMARY KEY AUTOINCREMENT, task_type TEXT, target_date TEXT, status TEXT DEFAULT "pending", created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)')
    
    # 2. Insert a Mock Task
    task_type = 'refresh_dimensions' # Small task to test IPC without Odoo
    target_date = datetime.now().strftime("%Y-%m-%d")
    
    print(f"1. Admin UI: Enqueueing task '{task_type}' for {target_date}...")
    cursor = conn.execute("INSERT INTO queue (task_type, target_date, status) VALUES (?, ?, 'pending')", (task_type, target_date))
    task_id = cursor.lastrowid
    conn.commit()
    conn.close()
    
    # 3. Start Scheduler process in background for a short burst
    print("2. System: Starting Scheduler for processing...")
    # We'll run a modified version of scheduler that checks once and exits for testing purposes
    # Or just use the real one and kill it
    
    # Let's create a test runner for the scheduler logic
    test_scheduler_script = """
import sys
import os
sys.path.append(os.getcwd())
from scheduler.main import process_queue
import sqlite3

# Run the polling logic once
print("Scheduler: Polling queue...")
process_queue()
"""
    with open('temp_scheduler_test.py', 'w') as f:
        f.write(test_scheduler_script)
    
    # 4. Run the scheduler logic
    # We need to mock dimensions.refresh_dimensions_incremental to avoid Odoo call
    from unittest.mock import patch
    
    print("3. Scheduler: Picking up and executing task...")
    
    # Instead of subprocess, let's run the logic here with mocks
    with patch('etl.extract.dimensions.refresh_dimensions_incremental') as mock_dim:
        mock_dim.return_value = True
        
        # Manually trigger the process_queue logic from scheduler/main.py
        from scheduler.main import process_queue
        import scheduler.main
        # Re-patch the global inside scheduler.main to point to the correct DB
        q_path = Path(queue_db).resolve()
        scheduler.main.QUEUE_DB = q_path
        print(f"DEBUG: Setting QUEUE_DB to {q_path}")
        
        process_queue()
        
    # 5. Verify status change
    # Wait a bit for sqlite file consistency across different connections if needed
    time.sleep(1) 
    conn = sqlite3.connect(queue_db)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM queue WHERE id = ?", (task_id,)).fetchone()
    
    # DEBUG: show all rows
    # rows = conn.execute("SELECT * FROM queue").fetchall()
    # for r in rows: print(dict(r))

    print(f"\n4. Admin UI: Final Job Status for task {task_id}: {row['status']}")
    
    if row['status'] == 'completed':
        print("\n✅ Admin Queue IPC Test PASSED!")
    else:
        print(f"\n❌ Admin Queue IPC Test FAILED! Status: {row['status']}")
    
    conn.close()

if __name__ == "__main__":
    trigger_admin_job()
