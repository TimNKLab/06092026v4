
import sys
import os
sys.path.append(os.getcwd())
from scheduler.main import process_queue
import sqlite3

# Run the polling logic once
print("Scheduler: Polling queue...")
process_queue()
