"""Thorough test for overview / executive page.

Tests all query functions and figure builders called by pages/home.py
(the Executive Overview page; there is no separate pages/executive.py).
Date range: 2025-02-10 → 2025-02-16 (1 week PoC data).
"""
import os
import sys
import time
from datetime import date, timedelta

os.environ['DATA_LAKE_ROOT'] = './data-lake'
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
import pytest

from services.duckdb_connector import query_profit_summary, query_profit_trends
from services.profit_charts import build_profit_trends_chart, build_profit_margin_chart, build_top_products_profit_chart
from services.sales_charts import build_revenue_trend_chart, build_sales_by_principal_chart

TEST_START = date(2025, 2, 10)
TEST_END = date(2025, 2, 16)
REPORT_LINES = []


def _log(name, elapsed, status, detail=""):
    REPORT_LINES.append(f"| {name} | {elapsed:.3f}s | {status} | {detail} |")
    print(f"[TEST] {name}: {elapsed:.3f}s — {status} {detail}")


class TestOverviewQueries:
    """Test profit queries for overview/executive page."""

    def test_query_profit_summary_week(self):
        t0 = time.time()
        try:
            ps = query_profit_summary(TEST_START, TEST_END)
            elapsed = time.time() - t0
            assert isinstance(ps, dict)
            assert 'revenue' in ps
            assert 'cogs' in ps
            assert 'gross_profit' in ps
            assert 'gross_margin_pct' in ps
            assert 'transactions' in ps
            assert 'avg_transaction_value' in ps
            assert ps['revenue'] >= 0
            assert ps['gross_margin_pct'] >= 0
            _log("query_profit_summary(2025-02-10→16)", elapsed, "PASS",
                 f"rev={ps['revenue']:,.0f}, gm={ps['gross_margin_pct']:.1f}%")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("query_profit_summary(2025-02-10→16)", elapsed, "FAIL", str(exc))
            raise

    def test_query_profit_summary_single_day(self):
        t0 = time.time()
        try:
            ps = query_profit_summary(TEST_START, TEST_START)
            elapsed = time.time() - t0
            assert ps['revenue'] >= 0
            _log("query_profit_summary(2025-02-10)", elapsed, "PASS",
                 f"rev={ps['revenue']:,.0f}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("query_profit_summary(2025-02-10)", elapsed, "FAIL", str(exc))
            raise

    def test_query_profit_trends_daily(self):
        t0 = time.time()
        try:
            trends = query_profit_trends(TEST_START, TEST_END, period='daily')
            elapsed = time.time() - t0
            assert isinstance(trends, pd.DataFrame)
            assert 'date' in trends.columns
            assert 'revenue' in trends.columns
            assert 'gross_profit' in trends.columns
            assert 'gross_margin_pct' in trends.columns
            assert len(trends) == 7, f"Expected 7 rows, got {len(trends)}"
            # Verify dates align with range (no 1-day shift)
            first_date = trends['date'].iloc[0]
            last_date = trends['date'].iloc[-1]
            assert pd.to_datetime(first_date).date() == TEST_START, f"First date shifted: {first_date}"
            assert pd.to_datetime(last_date).date() == TEST_END, f"Last date shifted: {last_date}"
            _log("query_profit_trends(daily)", elapsed, "PASS", f"rows={len(trends)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("query_profit_trends(daily)", elapsed, "FAIL", str(exc))
            raise

    def test_query_profit_trends_weekly(self):
        t0 = time.time()
        try:
            trends = query_profit_trends(TEST_START, TEST_END, period='weekly')
            elapsed = time.time() - t0
            assert isinstance(trends, pd.DataFrame)
            assert len(trends) >= 1
            _log("query_profit_trends(weekly)", elapsed, "PASS", f"rows={len(trends)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("query_profit_trends(weekly)", elapsed, "FAIL", str(exc))
            raise

    def test_query_profit_trends_monthly(self):
        t0 = time.time()
        try:
            trends = query_profit_trends(TEST_START, TEST_END, period='monthly')
            elapsed = time.time() - t0
            assert isinstance(trends, pd.DataFrame)
            assert len(trends) >= 1
            _log("query_profit_trends(monthly)", elapsed, "PASS", f"rows={len(trends)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("query_profit_trends(monthly)", elapsed, "FAIL", str(exc))
            raise

    def test_delta_previous_period(self):
        """Verify previous period delta calculation works."""
        t0 = time.time()
        try:
            ps = query_profit_summary(TEST_START, TEST_END)
            days = (TEST_END - TEST_START).days + 1
            p_end = date.fromordinal(TEST_START.toordinal() - 1)
            p_start = date.fromordinal(TEST_START.toordinal() - days)
            ps_prev = query_profit_summary(p_start, p_end)
            rev = ps.get('revenue', 0)
            p_rev = ps_prev.get('revenue', 0)
            delta = rev - p_rev
            dpct = (delta / p_rev * 100) if p_rev else None
            elapsed = time.time() - t0
            _log("delta_previous_period", elapsed, "PASS",
                 f"prev={p_rev:,.0f}, delta={delta:,.0f}, pct={dpct:.1f}%" if dpct is not None else f"prev=0")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("delta_previous_period", elapsed, "FAIL", str(exc))
            raise


class TestOverviewCharts:
    """Test chart builders for overview/executive page."""

    def test_profit_trends_chart(self):
        t0 = time.time()
        try:
            fig = build_profit_trends_chart(TEST_START, TEST_END, period='daily')
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            assert len(fig.data) >= 3  # revenue, COGS, gross profit
            _log("build_profit_trends_chart", elapsed, "PASS", f"traces={len(fig.data)}")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_profit_trends_chart", elapsed, "FAIL", str(exc))
            raise

    def test_profit_margin_chart(self):
        t0 = time.time()
        try:
            fig = build_profit_margin_chart(TEST_START, TEST_END, period='daily')
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            assert len(fig.data) >= 1
            _log("build_profit_margin_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_profit_margin_chart", elapsed, "FAIL", str(exc))
            raise

    def test_top_products_profit_chart(self):
        t0 = time.time()
        try:
            fig = build_top_products_profit_chart(TEST_START, TEST_END, limit=20)
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            assert len(fig.data) >= 1
            _log("build_top_products_profit_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_top_products_profit_chart", elapsed, "FAIL", str(exc))
            raise

    def test_revenue_trend_chart(self):
        t0 = time.time()
        try:
            fig = build_revenue_trend_chart(TEST_START, TEST_END, period='daily')
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            assert len(fig.data) >= 1
            _log("build_revenue_trend_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_revenue_trend_chart", elapsed, "FAIL", str(exc))
            raise

    def test_sales_by_principal_chart(self):
        t0 = time.time()
        try:
            fig = build_sales_by_principal_chart(TEST_START, TEST_END)
            elapsed = time.time() - t0
            assert isinstance(fig, go.Figure)
            assert len(fig.data) >= 1
            _log("build_sales_by_principal_chart", elapsed, "PASS", "")
        except Exception as exc:
            elapsed = time.time() - t0
            _log("build_sales_by_principal_chart", elapsed, "FAIL", str(exc))
            raise


class TestOverviewChartsEmpty:
    """Chart builders must not crash on empty data."""

    def test_profit_trends_empty(self):
        fig = build_profit_trends_chart(TEST_START, TEST_START)
        assert isinstance(fig, go.Figure)

    def test_profit_margin_empty(self):
        fig = build_profit_margin_chart(TEST_START, TEST_START)
        assert isinstance(fig, go.Figure)

    def test_top_products_empty(self):
        fig = build_top_products_profit_chart(TEST_START, TEST_START)
        assert isinstance(fig, go.Figure)

    def test_revenue_trend_empty(self):
        fig = build_revenue_trend_chart(TEST_START, TEST_START)
        assert isinstance(fig, go.Figure)

    def test_sales_by_principal_empty(self):
        fig = build_sales_by_principal_chart(TEST_START, TEST_START)
        assert isinstance(fig, go.Figure)


def pytest_sessionfinish(session, exitstatus):
    report_path = './data-lake/admin/logs/overview_page_test_report.md'
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path, 'w') as f:
        f.write("# Overview / Executive Page Thorough Test Report\n\n")
        f.write(f"**Date:** 2026-06-06  \n")
        f.write(f"**Test Range:** {TEST_START} → {TEST_END}  \n")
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
            f.write("\n**All overview / executive page queries & charts executed without error.**\n")
        else:
            f.write("\n**Some tests failed. Check details above.**\n")
    print(f"\n[REPORT] Written to {report_path}")
