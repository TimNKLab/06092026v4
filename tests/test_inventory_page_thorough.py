"""Thorough unit test for inventory page queries & charts.

Tests all underlying functions called by pages/inventory.py callbacks:
- get_stock_levels_ledger (stock-levels tab)
- get_sell_through_analysis (sell-through tab)
- get_abc_analysis (abc-analysis tab)
- query_inventory_summary (executive summary cards)
- All chart builders from services/inventory_charts

Date range: 2025-02-10 only (single day / week range).
Output: timing report + assertion validation.
"""
import os
import sys
import time
import traceback
from datetime import date

os.environ['DATA_LAKE_ROOT'] = './data-lake'
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
import plotly.graph_objects as go
import pytest

from services.inventory_metrics import (
    get_stock_levels_ledger,
    get_sell_through_analysis,
    get_abc_analysis,
    query_inventory_summary,
)
from services.inventory_charts import (
    build_abc_pareto_chart,
    build_abc_category_distribution_chart,
    build_stock_cover_distribution_chart,
    build_low_stock_chart,
    build_sell_through_by_category_chart,
    build_sell_through_top_bottom_chart,
)

# ── Configuration ───────────────────────────────────────────────────────
TEST_DATE = date(2025, 2, 10)
TEST_END = date(2025, 2, 16)   # 1 week for sell-through & ABC
REPORT_LINES = []

def _log(name, elapsed, status, detail=""):
    REPORT_LINES.append(f"| {name} | {elapsed:.3f}s | {status} | {detail} |")
    print(f"[TEST] {name}: {elapsed:.3f}s — {status} {detail}")

# ── Tests ───────────────────────────────────────────────────────────────

class TestInventoryQueries:
    """Test all inventory metric queries."""

    def test_stock_levels_ledger_baseline(self):
        t0 = time.time()
        try:
            result = get_stock_levels_ledger(TEST_DATE)
            elapsed = time.time() - t0
            assert isinstance(result, dict)
            assert 'items' in result
            assert 'summary' in result
            df = result['items']
            assert isinstance(df, pd.DataFrame)
            assert 'product_id' in df.columns
            assert 'on_hand_qty' in df.columns
            assert len(df) > 0
            summary = result['summary']
            assert 'total_on_hand' in summary
            _log("get_stock_levels_ledger(2025-02-10)", elapsed, "PASS", f"rows={len(df)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("get_stock_levels_ledger(2025-02-10)", elapsed, "FAIL", str(exc))
            raise

    def test_stock_levels_ledger_week_end(self):
        t0 = time.time()
        try:
            result = get_stock_levels_ledger(TEST_END)
            elapsed = time.time() - t0
            df = result['items']
            assert len(df) > 0
            _log("get_stock_levels_ledger(2025-02-16)", elapsed, "PASS", f"rows={len(df)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("get_stock_levels_ledger(2025-02-16)", elapsed, "FAIL", str(exc))
            raise

    def test_sell_through_analysis(self):
        t0 = time.time()
        try:
            result = get_sell_through_analysis(TEST_DATE, TEST_END)
            elapsed = time.time() - t0
            assert isinstance(result, dict)
            assert 'items' in result
            assert 'categories' in result
            assert 'summary' in result
            df = result['items']
            assert isinstance(df, pd.DataFrame)
            assert 'sell_through' in df.columns
            summary = result['summary']
            assert 'sell_through' in summary
            assert 0 <= summary['sell_through'] <= 1
            _log("get_sell_through_analysis(2025-02-10→16)", elapsed, "PASS",
                 f"rows={len(df)}, st={summary['sell_through']:.1%}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("get_sell_through_analysis(2025-02-10→16)", elapsed, "FAIL", str(exc))
            raise

    def test_abc_analysis(self):
        t0 = time.time()
        try:
            result = get_abc_analysis(TEST_DATE, TEST_END)
            elapsed = time.time() - t0
            assert isinstance(result, dict)
            assert 'items' in result
            assert 'summary' in result
            assert 'categories' in result
            df = result['items']
            assert isinstance(df, pd.DataFrame)
            assert 'abc_class' in df.columns
            summary = result['summary']
            assert len(summary) >= 3  # A, B, C
            _log("get_abc_analysis(2025-02-10→16)", elapsed, "PASS", f"rows={len(df)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("get_abc_analysis(2025-02-10→16)", elapsed, "FAIL", str(exc))
            raise

    def test_query_inventory_summary(self):
        t0 = time.time()
        try:
            result = query_inventory_summary(TEST_END, lookback_days=7)
            elapsed = time.time() - t0
            assert isinstance(result, dict)
            assert 'total_sku_count' in result
            assert 'total_inventory_value' in result
            assert result['total_sku_count'] >= 0
            _log("query_inventory_summary(2025-02-16, 7d)", elapsed, "PASS",
                 f"skus={result['total_sku_count']:,}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("query_inventory_summary(2025-02-16, 7d)", elapsed, "FAIL", str(exc))
            raise


class TestInventoryCharts:
    """Test all inventory chart builders with real data."""

    def test_stock_cover_chart(self):
        t0 = time.time()
        try:
            result = get_stock_levels_ledger(TEST_END)
            fig = build_stock_cover_distribution_chart(
                result['items'], TEST_END, 30, 7
            )
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            _log("build_stock_cover_distribution_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_stock_cover_distribution_chart", elapsed, "FAIL", str(exc))
            raise

    def test_low_stock_chart(self):
        t0 = time.time()
        try:
            result = get_stock_levels_ledger(TEST_END)
            fig = build_low_stock_chart(result['items'], TEST_END, 7)
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            _log("build_low_stock_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_low_stock_chart", elapsed, "FAIL", str(exc))
            raise

    def test_sell_through_category_chart(self):
        t0 = time.time()
        try:
            result = get_sell_through_analysis(TEST_DATE, TEST_END)
            fig = build_sell_through_by_category_chart(
                result['categories'], TEST_DATE, TEST_END
            )
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            _log("build_sell_through_by_category_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_sell_through_by_category_chart", elapsed, "FAIL", str(exc))
            raise

    def test_sell_through_top_bottom_chart(self):
        t0 = time.time()
        try:
            result = get_sell_through_analysis(TEST_DATE, TEST_END)
            fig = build_sell_through_top_bottom_chart(
                result['items'], TEST_DATE, TEST_END
            )
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            _log("build_sell_through_top_bottom_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_sell_through_top_bottom_chart", elapsed, "FAIL", str(exc))
            raise

    def test_abc_pareto_chart(self):
        t0 = time.time()
        try:
            result = get_abc_analysis(TEST_DATE, TEST_END)
            fig = build_abc_pareto_chart(result['items'], TEST_DATE, TEST_END)
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            _log("build_abc_pareto_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_abc_pareto_chart", elapsed, "FAIL", str(exc))
            raise

    def test_abc_category_chart(self):
        t0 = time.time()
        try:
            result = get_abc_analysis(TEST_DATE, TEST_END)
            fig = build_abc_category_distribution_chart(
                result['categories'], TEST_DATE, TEST_END
            )
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            _log("build_abc_category_distribution_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_abc_category_distribution_chart", elapsed, "FAIL", str(exc))
            raise


class TestInventoryChartsEmpty:
    """Chart builders must not crash on empty data."""

    def test_stock_cover_empty(self):
        fig = build_stock_cover_distribution_chart(pd.DataFrame(), TEST_END, 30, 7)
        assert isinstance(fig, go.Figure)

    def test_low_stock_empty(self):
        fig = build_low_stock_chart(pd.DataFrame(), TEST_END, 7)
        assert isinstance(fig, go.Figure)

    def test_sell_through_category_empty(self):
        fig = build_sell_through_by_category_chart(pd.DataFrame(), TEST_DATE, TEST_END)
        assert isinstance(fig, go.Figure)

    def test_sell_through_top_bottom_empty(self):
        fig = build_sell_through_top_bottom_chart(pd.DataFrame(), TEST_DATE, TEST_END)
        assert isinstance(fig, go.Figure)

    def test_abc_pareto_empty(self):
        fig = build_abc_pareto_chart(pd.DataFrame(), TEST_DATE, TEST_END)
        assert isinstance(fig, go.Figure)

    def test_abc_category_empty(self):
        fig = build_abc_category_distribution_chart(pd.DataFrame(), TEST_DATE, TEST_END)
        assert isinstance(fig, go.Figure)


# ── Report writer ─────────────────────────────────────────────────────

def pytest_sessionfinish(session, exitstatus):
    report_path = './data-lake/admin/logs/inventory_page_test_report.md'
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path, 'w') as f:
        f.write("# Inventory Page Thorough Test Report\n\n")
        f.write(f"**Date:** 2026-06-06  \n")
        f.write(f"**Test Range:** {TEST_DATE} → {TEST_END}  \n")
        f.write(f"**Status:** {'PASS' if exitstatus == 0 else 'FAIL'}  \n\n")
        f.write("## Query & Chart Timing\n\n")
        f.write("| Query / Chart | Time | Status | Detail |\n")
        f.write("|---------------|------|--------|--------|\n")
        for line in REPORT_LINES:
            f.write(line + "\n")
        f.write("\n## Summary\n\n")
        f.write(f"- Total tests executed: {len(REPORT_LINES)}\n")
        pass_count = sum(1 for l in REPORT_LINES if "| PASS |" in l)
        fail_count = sum(1 for l in REPORT_LINES if "| FAIL |" in l)
        f.write(f"- Passed: {pass_count}\n")
        f.write(f"- Failed: {fail_count}\n")
        if fail_count == 0:
            f.write("\n**All inventory page queries & charts executed without error.**\n")
        else:
            f.write("\n**Some tests failed. Check details above.**\n")
    print(f"\n[REPORT] Written to {report_path}")
