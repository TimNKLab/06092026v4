#!/usr/bin/env python3
"""One-day vendor partner/commercial-partner smoke test.

Pulls one day of purchase orders + vendor bills from Odoo, refreshes
`dim_partners`, writes facts, builds `agg_vendor_company_daily`, and prints a
small validation summary focused on company-level vendor IDs.

Requires Odoo env vars to be set via `.env` or shell:
  ODOO_HOST, ODOO_DB, ODOO_USERNAME, ODOO_API_KEY
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(__file__), '..', '.env'))
except Exception:
    pass

os.environ.setdefault('DATA_LAKE_ROOT', os.path.abspath('data-lake'))
os.environ.setdefault('ETL_LOG_DIR', os.path.abspath('logs'))

import polars as pl

from etl.config import (
    DATA_LAKE_ROOT, RAW_PURCHASE_ORDERS_PATH, RAW_PURCHASE_ORDER_LINES_PATH,
)
from etl.core.schema import partition_path
from etl.io_parquet import atomic_write_parquet
from etl.extract.dimensions import refresh_dimensions_incremental
from etl.extract.invoices import extract_purchase_invoice_lines_impl
from etl.extract.purchase_orders import extract_purchase_orders_impl
from etl.load.raw import save_raw_purchase_invoice_lines
from etl.transform.invoices import clean_purchase_invoice_lines
from etl.transform.purchase_orders import clean_purchase_orders, clean_purchase_order_lines
from etl.load.star_schema import (
    update_fact_purchases, update_fact_purchase_orders, update_fact_purchase_order_lines,
    update_agg_vendor_company_daily,
)
from etl.core.vendor_aggregator import build_vendor_company_daily_aggregate

TARGET_DATE = os.environ.get('TARGET_DATE', '2025-02-10')
LOVANI_ID = int(os.environ.get('FOCUS_VENDOR_COMPANY_ID', '1771'))


def _require_env():
    missing = [k for k in ['ODOO_HOST', 'ODOO_DB', 'ODOO_USERNAME', 'ODOO_API_KEY'] if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"Missing Odoo env vars: {', '.join(missing)}")


def _read_partition(dataset: str) -> pl.DataFrame:
    path = partition_path(os.path.join(DATA_LAKE_ROOT, 'star-schema', dataset), TARGET_DATE)
    if not os.path.isdir(path):
        return pl.DataFrame()
    return pl.read_parquet(os.path.join(path, '*.parquet'))


def _print_focus(df: pl.DataFrame, label: str):
    print(f"\n=== {label} ===")
    if df.is_empty():
        print('empty')
        return
    cols = [c for c in [
        'date', 'order_id', 'move_id', 'vendor_id', 'vendor_name',
        'vendor_commercial_partner_id', 'vendor_commercial_partner_name',
        'purchase_order_id', 'total_po_value', 'po_count', 'total_bill_value',
        'lead_time_days_sum', 'lead_time_po_count'
    ] if c in df.columns]
    focus = df
    if 'vendor_commercial_partner_id' in df.columns:
        focus = df.filter(pl.col('vendor_commercial_partner_id') == LOVANI_ID)
    elif 'vendor_company_id' in df.columns:
        focus = df.filter(pl.col('vendor_company_id') == LOVANI_ID)
    if focus.is_empty():
        print(f'No rows for focus commercial/company partner_id={LOVANI_ID}. Showing top 10 rows instead.')
        focus = df.head(10)
    print(focus.select(cols if cols else df.columns).head(20))



def _save_raw_purchase_orders(extraction_result: dict) -> str:
    target_date = extraction_result['target_date']
    year, month, day = target_date.split('-')
    path = os.path.join(RAW_PURCHASE_ORDERS_PATH, f'year={year}', f'month={month}', f'day={day}')
    os.makedirs(path, exist_ok=True)
    schema = {
        'order_id': pl.Int64, 'order_ref': pl.Utf8, 'vendor_id': pl.Int64,
        'date_approve': pl.Utf8, 'date_order': pl.Utf8, 'state': pl.Utf8, 'currency_id': pl.Int64,
    }
    rows = [{k: row.get(k) for k in schema} for row in extraction_result.get('orders', [])]
    df = pl.DataFrame(rows, schema=schema) if rows else pl.DataFrame(schema=schema)
    output = os.path.join(path, f'purchase_orders_{target_date}.parquet')
    atomic_write_parquet(df, output)
    return output


def _save_raw_purchase_order_lines(extraction_result: dict) -> str:
    target_date = extraction_result['target_date']
    year, month, day = target_date.split('-')
    path = os.path.join(RAW_PURCHASE_ORDER_LINES_PATH, f'year={year}', f'month={month}', f'day={day}')
    os.makedirs(path, exist_ok=True)
    schema = {
        'line_id': pl.Int64, 'order_id': pl.Int64, 'product_id': pl.Int64,
        'product_qty': pl.Float64, 'qty_received': pl.Float64,
        'price_unit': pl.Float64, 'price_subtotal': pl.Float64, 'date_planned': pl.Utf8,
    }
    rows = [{k: row.get(k) for k in schema} for row in extraction_result.get('lines', [])]
    df = pl.DataFrame(rows, schema=schema) if rows else pl.DataFrame(schema=schema)
    output = os.path.join(path, f'purchase_order_lines_{target_date}.parquet')
    atomic_write_parquet(df, output)
    return output

def main() -> int:
    _require_env()
    print(f'DATA_LAKE_ROOT={DATA_LAKE_ROOT}')
    print(f'Target date={TARGET_DATE}')
    print(f'Focus vendor company id={LOVANI_ID}')

    print('\n1) Refresh dim_partners...')
    print(refresh_dimensions_incremental(['partners']))

    print('\n2) Pull vendor bills / fact_purchases...')
    bills = extract_purchase_invoice_lines_impl(TARGET_DATE)
    print(f"   extracted vendor bill lines: {bills.get('count', len(bills.get('lines', [])))}")
    raw_bills = save_raw_purchase_invoice_lines(bills)
    clean_bills = clean_purchase_invoice_lines(raw_bills, TARGET_DATE)
    fact_bills = update_fact_purchases(pl.read_parquet(clean_bills), TARGET_DATE)
    print(f'   fact_purchases: {fact_bills}')

    print('\n3) Pull purchase orders / fact_purchase_orders...')
    po = extract_purchase_orders_impl(TARGET_DATE)
    print(f"   extracted POs: {po.get('count', len(po.get('orders', [])))} orders, {len(po.get('lines', []))} lines")
    raw_orders = _save_raw_purchase_orders(po)
    raw_lines = _save_raw_purchase_order_lines(po)
    clean_orders = clean_purchase_orders(raw_orders, TARGET_DATE)
    clean_lines = clean_purchase_order_lines(raw_lines, TARGET_DATE)
    fact_orders = update_fact_purchase_orders(pl.read_parquet(clean_orders), TARGET_DATE)
    fact_lines = update_fact_purchase_order_lines(pl.read_parquet(clean_lines), TARGET_DATE)
    print(f'   fact_purchase_orders: {fact_orders}')
    print(f'   fact_purchase_order_lines: {fact_lines}')

    print('\n4) Build vendor company aggregate...')
    vendor_agg_df = build_vendor_company_daily_aggregate(TARGET_DATE)
    vendor_agg = update_agg_vendor_company_daily(vendor_agg_df, TARGET_DATE)
    print(f'   agg_vendor_company_daily: {vendor_agg}')

    fact_purchases = _read_partition('fact_purchases')
    fact_pos = _read_partition('fact_purchase_orders')
    agg = _read_partition('agg_vendor_company_daily')

    _print_focus(fact_purchases, 'fact_purchases vendor partner IDs')
    _print_focus(fact_pos, 'fact_purchase_orders vendor partner IDs')
    if not agg.is_empty():
        print('\n=== agg_vendor_company_daily Lovani/company rows ===')
        print(agg.filter(pl.col('vendor_company_id') == LOVANI_ID).head(20))
        print('\nTop aggregate rows:')
        print(agg.sort('total_po_value', descending=True).head(20))

    print('\nDone.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
