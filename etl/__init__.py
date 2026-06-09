"""ETL package for nkdash.

This package contains the modular ETL implementation used by Solo Mode:
- extract/  : Odoo RPC extractors
- transform/: Polars cleaning
- load/     : Parquet star-schema writers
- core/     : pure business logic + full_sync orchestrator
- tasks.py  : plain-function TASK_REGISTRY (no Celery)

The scheduler (`scheduler/main.py`) and the Streamlit Full Odoo Sync drive this
package directly. The legacy Celery god-file `etl_tasks.py` has been removed.
"""
