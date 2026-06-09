"""Automated dashboard performance audit with latency thresholds.

Runs all dashboard-facing queries and chart builders, asserts each completes
within MAX_LATENCY_SEC. Fails the test if any operation exceeds budget.
"""

import os
import sys
import time
from datetime import date, timedelta

import pandas as pd
import plotly.express as px
import pytest

os.environ['DATA_LAKE_ROOT'] = './data-lake'
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from services.duckdb_connector import (
    query_sales_trends,
    query_profit_summary,
    query_top_products,
    query_revenue_comparison,
    query_sales_by_principal,
    query_hourly_sales_pattern,
    query_hourly_sales_heatmap,
    query_overview_summary,
    query_profit_trends,
    query_profit_by_product,
)
from services.inventory_metrics import get_stock_levels_ledger


# ── Configuration ────────────────────────────────────────────────────────

MAX_LATENCY_SEC = 2.0
TODAY = date(2025, 3, 15)
START_30D = TODAY - timedelta(days=30)
START_1Y = TODAY - timedelta(days=365)


# ── Helper ───────────────────────────────────────────────────────────────

def _timed_assert(name, func, *args, **kwargs):
    """Execute func and assert it completes within MAX_LATENCY_SEC."""
    t0 = time.time()
    try:
        result = func(*args, **kwargs)
    except Exception as exc:
        pytest.fail(f"{name} raised {exc}")
    elapsed = time.time() - t0
    assert elapsed < MAX_LATENCY_SEC, f"{name} took {elapsed:.3f}s (max {MAX_LATENCY_SEC}s)"
    return result, elapsed


# ── DuckDB Query Latency Tests ───────────────────────────────────────────

class TestDuckDBQueryLatency:
    def test_query_revenue_comparison(self):
        _timed_assert("query_revenue_comparison", query_revenue_comparison, START_30D, TODAY)

    def test_query_sales_trends_daily(self):
        _timed_assert("query_sales_trends(daily)", query_sales_trends, START_30D, TODAY, 'daily')

    def test_query_sales_trends_monthly(self):
        _timed_assert("query_sales_trends(monthly)", query_sales_trends, START_1Y, TODAY, 'monthly')

    def test_query_top_products(self):
        _timed_assert("query_top_products", query_top_products, START_30D, TODAY, limit=20)

    def test_query_sales_by_principal(self):
        _timed_assert("query_sales_by_principal", query_sales_by_principal, START_30D, TODAY, limit=20)

    def test_query_hourly_sales_pattern(self):
        _timed_assert("query_hourly_sales_pattern", query_hourly_sales_pattern, TODAY)

    def test_query_hourly_sales_heatmap_mtd(self):
        _timed_assert("query_hourly_sales_heatmap(MTD)", query_hourly_sales_heatmap, START_30D, TODAY)

    def test_query_overview_summary(self):
        _timed_assert("query_overview_summary", query_overview_summary, START_30D, TODAY)

    def test_query_profit_summary(self):
        _timed_assert("query_profit_summary", query_profit_summary, START_30D, TODAY)

    def test_query_profit_trends(self):
        _timed_assert("query_profit_trends", query_profit_trends, START_30D, TODAY, 'daily')

    def test_query_profit_by_product(self):
        _timed_assert("query_profit_by_product", query_profit_by_product, START_30D, TODAY, limit=20)


# ── Inventory Fast-path Latency Tests ────────────────────────────────────

class TestInventoryFastPathLatency:
    def test_get_stock_levels_ledger_fast_path(self):
        _timed_assert("get_stock_levels_ledger(2025-02-11)", get_stock_levels_ledger, date(2025, 2, 11))

    def test_get_stock_levels_ledger_recent_fast_path(self):
        _timed_assert("get_stock_levels_ledger(2025-03-10)", get_stock_levels_ledger, date(2025, 3, 10))


# ── Chart Builder Simulation (smoke test) ───────────────────────────────

class TestChartBuilderSmoke:
    def test_px_line_from_query_data(self):
        df = query_sales_trends(START_30D, TODAY, 'daily')
        assert isinstance(df, pd.DataFrame)
        if not df.empty:
            t0 = time.time()
            fig = px.line(df, x='date', y='revenue')
            elapsed = time.time() - t0
            assert elapsed < MAX_LATENCY_SEC, f"px.line took {elapsed:.3f}s"
            assert fig is not None
