"""Test chart structures and defensive empty-data handling.

Validates that all chart builder functions return valid Plotly go.Figure
objects, even when given empty or None data.
"""

import os
import sys

os.environ['DATA_LAKE_ROOT'] = './data-lake'
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import date, timedelta

import pandas as pd
import plotly.graph_objects as go
import pytest

from services.inventory_charts import (
    build_abc_pareto_chart,
    build_stock_cover_distribution_chart,
    build_low_stock_chart,
    build_sell_through_by_category_chart,
    build_sell_through_top_bottom_chart,
    build_abc_category_distribution_chart,
)
from services.sales_charts import (
    build_revenue_trend_chart,
    build_sales_by_principal_chart,
    build_daily_revenue_chart,
    build_category_breakdown_chart,
    build_category_sankey_chart,
    build_hourly_heatmap_chart,
)
from services.profit_charts import (
    build_profit_trends_chart,
    build_profit_margin_chart,
    build_top_products_profit_chart,
)


# ── Helpers ────────────────────────────────────────────────────────────

def _assert_valid_figure(fig, title_substring=None):
    assert isinstance(fig, go.Figure), f"Expected go.Figure, got {type(fig)}"
    assert fig.layout is not None
    if title_substring:
        title_text = fig.layout.title.text if fig.layout.title else ''
        assert title_substring in (title_text or ''), f"Expected title containing '{title_substring}', got '{title_text}'"


# ── Inventory Charts ───────────────────────────────────────────────────

class TestInventoryCharts:
    def test_abc_pareto_empty(self):
        fig = build_abc_pareto_chart(pd.DataFrame(), date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'ABC Pareto')

    def test_stock_cover_empty(self):
        fig = build_stock_cover_distribution_chart(pd.DataFrame(), date(2025, 2, 10), 30, 7)
        _assert_valid_figure(fig, 'Days of Sales Distribution')

    def test_low_stock_empty(self):
        fig = build_low_stock_chart(pd.DataFrame(), date(2025, 2, 10), 7)
        _assert_valid_figure(fig, 'Low Stock SKUs')

    def test_sell_through_category_empty(self):
        fig = build_sell_through_by_category_chart(pd.DataFrame(), date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Sell-through by Category')

    def test_sell_through_top_bottom_empty(self):
        fig = build_sell_through_top_bottom_chart(pd.DataFrame(), date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Top/Bottom Sell-through SKUs')

    def test_abc_category_distribution_empty(self):
        fig = build_abc_category_distribution_chart(pd.DataFrame(), date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'ABC Distribution by Category')

    def test_abc_pareto_valid_data(self):
        df = pd.DataFrame({
            'product_name': ['Product A', 'Product B', 'Product C'],
            'revenue': [1000.0, 500.0, 100.0],
            'cumulative_share': [0.6, 0.9, 1.0],
            'abc_class': ['A', 'B', 'C'],
        })
        fig = build_abc_pareto_chart(df, date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'ABC Pareto')
        assert len(fig.data) >= 2  # Bar + line


# ── Sales Charts ───────────────────────────────────────────────────────

class TestSalesCharts:
    def test_revenue_trend_empty(self):
        fig = build_revenue_trend_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Revenue Trend')

    def test_sales_by_principal_empty(self):
        fig = build_sales_by_principal_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Sales by Principal')

    def test_daily_revenue_empty(self):
        fig = build_daily_revenue_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Daily Revenue')

    def test_category_breakdown_empty(self):
        fig = build_category_breakdown_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Sales by Category')

    def test_category_sankey_empty(self):
        fig = build_category_sankey_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Sales Flow')

    def test_hourly_heatmap_empty(self):
        fig = build_hourly_heatmap_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Hourly Sales Pattern')


# ── Profit Charts ──────────────────────────────────────────────────────

class TestProfitCharts:
    def test_profit_trends_empty(self):
        fig = build_profit_trends_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Profit Trends')

    def test_profit_margin_empty(self):
        fig = build_profit_margin_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Profit Margin')

    def test_top_products_profit_empty(self):
        fig = build_top_products_profit_chart(date(2025, 2, 10), date(2025, 2, 10))
        _assert_valid_figure(fig, 'Top Products by Profit')


# ── Inventory Pages Callback robustness ────────────────────────────────

class TestInventoryPageHelpers:
    def test_empty_figure_is_valid(self):
        from pages.inventory import _empty_figure
        fig = _empty_figure()
        assert isinstance(fig, go.Figure)
        assert fig.layout.annotations is not None
