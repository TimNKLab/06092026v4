from datetime import date
from typing import Dict
import pandas as pd
import time

from services.duckdb_connector import (
    query_vendor_performance_summary,
    query_vendor_lead_time,
    query_vendor_cost_trend,
)


def get_vendor_performance_summary(start_date: date, end_date: date, limit: int = 20) -> pd.DataFrame:
    if start_date > end_date:
        start_date, end_date = end_date, start_date
    try:
        return query_vendor_performance_summary(start_date, end_date, limit)
    except Exception as e:
        return pd.DataFrame(columns=[
            'vendor_name', 'total_orders', 'total_po_value', 'total_ordered_qty',
            'total_received_qty', 'service_level', 'avg_lead_time_days',
            'lead_time_po_count', 'total_bill_value', 'total_bills',
            'concentration_pct'
        ])


def get_vendor_lead_time(start_date: date, end_date: date, limit: int = 20) -> pd.DataFrame:
    if start_date > end_date:
        start_date, end_date = end_date, start_date
    try:
        return query_vendor_lead_time(start_date, end_date, limit)
    except Exception as e:
        return pd.DataFrame(columns=['vendor_name', 'avg_lead_time_days', 'po_count'])


def get_vendor_cost_trend(start_date: date, end_date: date, limit: int = 20) -> pd.DataFrame:
    if start_date > end_date:
        start_date, end_date = end_date, start_date
    try:
        return query_vendor_cost_trend(start_date, end_date, limit)
    except Exception as e:
        return pd.DataFrame(columns=['vendor_name', 'month', 'avg_price_unit', 'total_value', 'line_count'])
