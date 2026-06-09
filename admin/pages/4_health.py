import streamlit as st
import sys
import os
import sqlite3

# Ensure import paths resolve
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from admin.theme import apply_cohere_theme
from admin.core import get_etl_state, init_admin_directories, QUEUE_DB

st.set_page_config(page_title="ETL Health", page_icon="❤️", layout="wide")
apply_cohere_theme()

st.title("❤️ ETL Health Status")
st.markdown("Overview of the ETL system's operational status.")

state = get_etl_state()

if not state:
    st.warning("No state file found. The ETL scheduler may not have run yet.")
else:
    last_run = state.get("last_run_time", "Unknown")
    status = state.get("last_status", "Unknown")
    
    col1, col2 = st.columns(2)
    
    with col1:
        if status == "success":
            st.success(f"**Last Run Status:** SUCCESS ✅")
        elif status == "failed":
            st.error(f"**Last Run Status:** FAILED ❌")
        else:
            st.info(f"**Last Run Status:** {status}")
            
    with col2:
        st.info(f"**Last Run Time:** {last_run}")
        
    st.divider()
    
    st.subheader("Raw State Data")
    st.json(state)

st.divider()
st.subheader("Queue Database Health")

queue_exists = QUEUE_DB.exists()
queue_has_table = False
queue_rows = None
queue_error = None
try:
    init_admin_directories()
    with sqlite3.connect(QUEUE_DB) as conn:
        queue_has_table = bool(
            conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='queue'"
            ).fetchone()
        )
        if queue_has_table:
            queue_rows = conn.execute("SELECT COUNT(*) FROM queue").fetchone()[0]
except Exception as e:
    queue_error = str(e)

c1, c2, c3 = st.columns(3)
c1.metric("Queue DB", "Present" if queue_exists else "Missing")
c2.metric("queue table", "OK" if queue_has_table else "Missing")
c3.metric("Queue Rows", queue_rows if queue_rows is not None else "N/A")

st.code(str(QUEUE_DB), language="text")

if queue_error:
    st.error(f"Queue health check error: {queue_error}")

if st.button("Repair Queue Schema"):
    try:
        init_admin_directories()
        st.success("Queue schema repaired/verified. Restart scheduler if it was spamming errors.")
    except Exception as e:
        st.error(f"Failed to repair queue schema: {e}")

if st.button("Refresh Status"):
    st.rerun()
