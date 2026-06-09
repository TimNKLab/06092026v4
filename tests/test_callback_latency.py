"""Benchmark chart builder and query callback latency.

Ensures all dashboard-facing builders complete in < 2 seconds on
synthetic or real data, matching the M12 fast-path guarantee.
"""

import os
import sys
import time

os.environ['DATA_LAKE_ROOT'] = './data-lake'
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from datetime import date, timedelta

import pandas as pd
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
    build_category_sankey_chart,
    build_hourly_heatmap_chart,
)
from services.profit_charts import (
    build_profit_trends_chart,
    build_profit_margin_chart,
    build_top_products_profit_chart,
)
from services.inventory_metrics import get_stock_levels_ledger


# ── Thresholds ─────────────────────────────────────────────────────────

MAX_QUERY_SEC = 2.0
MAX_CHART_SEC = 2.0


# ── Fixtures ─────────────────────────────────────────────────────────────

@pytest.fixture
def sample_abc_df() -> pd.DataFrame:
    return pd.DataFrame({
        'product_name': [f'Product {i}' for i in range(500)],
        'revenue': [1000.0 - i for i in range(500)],
        'cumulative_share': [i / 500.0 for i in range(1, 501)],
        'abc_class': ['A'] * 50 + ['B'] * 150 + ['C'] * 300,
    })


@pytest.fixture
def sample_stock_df() -> pd.DataFrame:
    return pd.DataFrame({
        'product_name': [f'Product {i}' for i in range(1000)],
        'on_hand_qty': [100.0] * 1000,
        'reserved_qty': [0.0] * 1000,
        'avg_daily_sold': [1.0] * 1000,
        'days_of_cover': [100.0] * 1000,
        'low_stock_flag': [False] * 1000,
        'dead_stock_flag': [False] * 1000,
    })


@pytest.fixture
def sample_sellthrough_df() -> pd.DataFrame:
    return pd.DataFrame({
        'product_id': list(range(200)),
        'product_name': [f'Product {i}' for i in range(200)],
        'product_category': ['Cat A'] * 100 + ['Cat B'] * 100,
        'begin_on_hand': [50.0] * 200,
        'units_received': [50.0] * 200,
        'units_sold': [40.0] * 200,
        'sell_through': [0.4] * 200,
    })


@pytest.fixture
def date_range():
    today = date(2025, 3, 15)
    return today - timedelta(days=30), today


# ── Inventory Chart Latency ────────────────────────────────────────────

class TestInventoryChartLatency:
    def test_abc_pareto_latency(self, sample_abc_df, date_range):
        t0 = time.time()
        build_abc_pareto_chart(sample_abc_df, *date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"abc_pareto took {elapsed:.3f}s"

    def test_stock_cover_latency(self, sample_stock_df, date_range):
        t0 = time.time()
        build_stock_cover_distribution_chart(sample_stock_df, date_range[1], 30, 7)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"stock_cover took {elapsed:.3f}s"

    def test_low_stock_latency(self, sample_stock_df, date_range):
        t0 = time.time()
        build_low_stock_chart(sample_stock_df, date_range[1], 7)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"low_stock took {elapsed:.3f}s"

    def test_sell_through_category_latency(self, sample_sellthrough_df, date_range):
        t0 = time.time()
        build_sell_through_by_category_chart(sample_sellthrough_df, *date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"sell_through_category took {elapsed:.3f}s"

    def test_sell_through_top_bottom_latency(self, sample_sellthrough_df, date_range):
        t0 = time.time()
        build_sell_through_top_bottom_chart(sample_sellthrough_df, *date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"sell_through_top_bottom took {elapsed:.3f}s"


# ── Sales Chart Latency ────────────────────────────────────────────────

class TestSalesChartLatency:
    def test_revenue_trend_latency(self, date_range):
        t0 = time.time()
        build_revenue_trend_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"revenue_trend took {elapsed:.3f}s"

    def test_sales_by_principal_latency(self, date_range):
        t0 = time.time()
        build_sales_by_principal_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"sales_by_principal took {elapsed:.3f}s"

    def test_daily_revenue_latency(self, date_range):
        t0 = time.time()
        build_daily_revenue_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"daily_revenue took {elapsed:.3f}s"

    def test_sankey_latency(self, date_range):
        t0 = time.time()
        build_category_sankey_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"sankey took {elapsed:.3f}s"

    def test_hourly_heatmap_latency(self, date_range):
        t0 = time.time()
        build_hourly_heatmap_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"hourly_heatmap took {elapsed:.3f}s"


# ── Profit Chart Latency ───────────────────────────────────────────────

class TestProfitChartLatency:
    def test_profit_trends_latency(self, date_range):
        t0 = time.time()
        build_profit_trends_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"profit_trends took {elapsed:.3f}s"

    def test_profit_margin_latency(self, date_range):
        t0 = time.time()
        build_profit_margin_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"profit_margin took {elapsed:.3f}s"

    def test_top_products_profit_latency(self, date_range):
        t0 = time.time()
        build_top_products_profit_chart(*date_range)
        elapsed = time.time() - t0
        assert elapsed < MAX_CHART_SEC, f"top_products_profit took {elapsed:.3f}s"


# ── Fast-path Inventory Metric Latency ─────────────────────────────────

class TestInventoryMetricsLatency:
    def test_get_stock_levels_ledger_fast_path(self):
        """Verify snapshot fast-path completes in < 2s."""
        t0 = time.time()
        result = get_stock_levels_ledger(date(2025, 2, 11))
        elapsed = time.time() - t0
        assert elapsed < MAX_QUERY_SEC, f"get_stock_levels_ledger took {elapsed:.3f}s"
        assert result['summary'] is not None
        assert len(result['items']) > 0
