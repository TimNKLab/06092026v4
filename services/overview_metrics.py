from datetime import date
from typing import Dict
import logging

from services.duckdb_connector import query_overview_summary as duckdb_query_overview_summary

logger = logging.getLogger(__name__)


def get_total_overview_summary(target_date_start: date, target_date_end: date = None) -> Dict:
    if not isinstance(target_date_start, date):
        target_date_start = date.today()
    if target_date_end is None:
        target_date_end = target_date_start

    try:
        return duckdb_query_overview_summary(target_date_start, target_date_end)
    except Exception as e:
        logger.warning("[OVERVIEW] DuckDB query failed: %s", e)
        import traceback
        traceback.print_exc()
        return {
            'target_date_start': target_date_start,
            'target_date_end': target_date_end,
            'today_amount': 0.0,
            'today_qty': 0.0,
            'prev_amount': 0.0,
            'categories_nested': {},
            'brands_nested': {},
        }
