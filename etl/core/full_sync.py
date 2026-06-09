"""Full Odoo range sync orchestration.

Pulls all dashboard-relevant datasets for a date range from Odoo, writes raw,
clean, star-schema facts, then materializes aggregates so Dash can read the
range immediately via DuckDB.

This module intentionally avoids Celery and can be called by the Python
`schedule` daemon, Streamlit Admin queue, or CLI scripts.
"""
from __future__ import annotations

import logging
import os
from datetime import date, timedelta
from typing import Any, Dict, Iterable, Optional

import polars as pl

from etl.config import (
    RAW_POS_ORDERS_PATH,
    RAW_SALE_ORDERS_PATH,
    RAW_PURCHASE_ORDERS_PATH,
    RAW_PURCHASE_ORDER_LINES_PATH,
    STAR_SCHEMA_PATH,
    FACT_PRODUCT_COST_EVENTS_PATH,
    FACT_PRODUCT_COST_LATEST_DAILY_PATH,
    FACT_SALES_LINES_PROFIT_PATH,
    AGG_PROFIT_DAILY_PATH,
    AGG_PROFIT_DAILY_BY_PRODUCT_PATH,
    AGG_SALES_DAILY_PATH,
    AGG_SALES_DAILY_BY_PRODUCT_PATH,
    AGG_SALES_DAILY_BY_PRINCIPAL_PATH,
)
from etl.core.executive_aggregator import build_executive_aggregates
from etl.core.inventory_aggregator import build_inventory_aggregates
from etl.core.profit_calculator import (
    build_product_cost_events,
    build_product_cost_latest_daily,
    build_profit_aggregates,
    build_sales_aggregates,
    build_sales_lines_profit,
)
from etl.core.schema import write_partitioned
from etl.core.vendor_aggregator import build_vendor_company_daily_aggregate
from etl.extract.dimensions import refresh_dimensions_incremental
from etl.extract.inventory_moves import extract_inventory_moves_impl
from etl.extract.invoices import extract_purchase_invoice_lines_impl, extract_sales_invoice_lines_impl
from etl.extract.pos import extract_pos_order_lines_impl
from etl.extract.pos_orders import extract_pos_orders_impl
from etl.extract.purchase_orders import extract_purchase_orders_impl
from etl.extract.sale_orders import extract_sale_orders_impl
from etl.extract.stock_quants import extract_stock_quants_impl
from etl.io_parquet import atomic_write_parquet
from etl.load.raw import (
    save_raw_data,
    save_raw_inventory_moves,
    save_raw_purchase_invoice_lines,
    save_raw_sales_invoice_lines,
    save_raw_stock_quants,
)
from etl.load.star_schema import (
    update_agg_executive_revenue_daily,
    update_agg_inventory_daily,
    update_agg_inventory_snapshot_daily,
    update_agg_vendor_company_daily,
    update_fact_invoice_sales,
    update_fact_inventory_moves,
    update_fact_pos_orders,
    update_fact_purchase_order_lines,
    update_fact_purchase_orders,
    update_fact_purchases,
    update_fact_sale_orders,
    update_fact_sales_pos,
    update_fact_stock_on_hand_snapshot,
)
from etl.transform.inventory import clean_inventory_moves, clean_stock_quants
from etl.transform.invoices import clean_purchase_invoice_lines, clean_sales_invoice_lines
from etl.transform.pos import clean_pos_data
from etl.transform.pos_orders import clean_pos_orders
from etl.transform.purchase_orders import clean_purchase_order_lines, clean_purchase_orders
from etl.transform.sale_orders import clean_sale_orders

logger = logging.getLogger(__name__)


POS_ORDER_RAW_SCHEMA = {
    'order_id': pl.Int64,
    'order_ref': pl.Utf8,
    'date_order': pl.Utf8,
    'pos_config_id': pl.Int64,
    'cashier_id': pl.Int64,
    'customer_id': pl.Int64,
    'amount_total': pl.Float64,
    'amount_tax': pl.Float64,
    'amount_paid': pl.Float64,
    'amount_return': pl.Float64,
    'state': pl.Utf8,
    'payment_method_ids': pl.Utf8,
}

SALE_ORDER_RAW_SCHEMA = {
    'order_id': pl.Int64,
    'order_ref': pl.Utf8,
    'date_order': pl.Utf8,
    'partner_id': pl.Int64,
    'amount_total': pl.Float64,
    'amount_untaxed': pl.Float64,
    'amount_tax': pl.Float64,
    'state': pl.Utf8,
}

PURCHASE_ORDER_RAW_SCHEMA = {
    'order_id': pl.Int64,
    'order_ref': pl.Utf8,
    'vendor_id': pl.Int64,
    'date_approve': pl.Utf8,
    'date_order': pl.Utf8,
    'state': pl.Utf8,
    'currency_id': pl.Int64,
}

PURCHASE_ORDER_LINE_RAW_SCHEMA = {
    'line_id': pl.Int64,
    'order_id': pl.Int64,
    'product_id': pl.Int64,
    'product_qty': pl.Float64,
    'qty_received': pl.Float64,
    'price_unit': pl.Float64,
    'price_subtotal': pl.Float64,
    'date_planned': pl.Utf8,
}


def iter_dates(start_date: date, end_date: date) -> Iterable[date]:
    if start_date > end_date:
        start_date, end_date = end_date, start_date
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def parse_date_or_range(target: str) -> tuple[date, date]:
    """Parse either `YYYY-MM-DD` or `YYYY-MM-DD to YYYY-MM-DD`."""
    if ' to ' in target:
        start_s, end_s = target.split(' to ', 1)
    else:
        start_s = end_s = target
    start = date.fromisoformat(start_s.strip())
    end = date.fromisoformat(end_s.strip())
    if start > end:
        start, end = end, start
    return start, end


def _partition_dir(base_path: str, target_date: str) -> str:
    year, month, day = target_date.split('-')
    return os.path.join(base_path, f'year={year}', f'month={month}', f'day={day}')


def _write_raw_records(
    rows: list[dict[str, Any]],
    schema: dict[str, pl.DataType],
    base_path: str,
    target_date: str,
    filename_prefix: str,
) -> str:
    dest = _partition_dir(base_path, target_date)
    os.makedirs(dest, exist_ok=True)
    normalized = [{key: row.get(key) for key in schema.keys()} for row in rows if isinstance(row, dict)]
    df = pl.DataFrame(normalized, schema=schema) if normalized else pl.DataFrame(schema=schema)
    output = os.path.join(dest, f'{filename_prefix}_{target_date}.parquet')
    atomic_write_parquet(df, output)
    return output


def _must_path(path: Optional[str], stage: str) -> str:
    if not path or not os.path.isfile(path):
        raise RuntimeError(f'{stage} did not produce a valid file path: {path}')
    return path


def _read_clean(path: Optional[str], stage: str) -> pl.DataFrame:
    return pl.read_parquet(_must_path(path, stage))


def sync_one_day(target_date: str, *, refresh_dimensions: bool = False) -> Dict[str, Any]:
    """Sync all supported datasets for a single date and build all aggregates."""
    result: Dict[str, Any] = {
        'date': target_date,
        'status': 'running',
        'extract': {},
        'facts': {},
        'aggregates': {},
        'errors': [],
    }

    if refresh_dimensions:
        logger.info("Refreshing dimensions for %s", target_date)
        result['dimensions'] = refresh_dimensions_incremental([
            'products', 'locations', 'uoms', 'partners', 'users', 'companies', 'lots'
        ])

    logger.info("[%s] Extract/load POS lines", target_date)
    pos_raw = save_raw_data(extract_pos_order_lines_impl(target_date))
    pos_clean = clean_pos_data(pos_raw, target_date)
    result['facts']['fact_sales'] = update_fact_sales_pos(_read_clean(pos_clean, 'POS clean'), target_date)

    logger.info("[%s] Extract/load POS order headers", target_date)
    pos_orders = extract_pos_orders_impl(target_date)
    result['extract']['pos_orders'] = pos_orders.get('count', len(pos_orders.get('orders', [])))
    pos_orders_raw = _write_raw_records(
        pos_orders.get('orders', []), POS_ORDER_RAW_SCHEMA,
        RAW_POS_ORDERS_PATH, target_date, 'pos_orders'
    )
    pos_orders_clean = clean_pos_orders(pos_orders_raw, target_date)
    result['facts']['fact_pos_orders'] = update_fact_pos_orders(_read_clean(pos_orders_clean, 'POS orders clean'), target_date)

    logger.info("[%s] Extract/load sale order headers", target_date)
    sale_orders = extract_sale_orders_impl(target_date)
    result['extract']['sale_orders'] = sale_orders.get('count', len(sale_orders.get('orders', [])))
    sale_orders_raw = _write_raw_records(
        sale_orders.get('orders', []), SALE_ORDER_RAW_SCHEMA,
        RAW_SALE_ORDERS_PATH, target_date, 'sale_orders'
    )
    sale_orders_clean = clean_sale_orders(sale_orders_raw, target_date)
    result['facts']['fact_sale_orders'] = update_fact_sale_orders(_read_clean(sale_orders_clean, 'Sale orders clean'), target_date)

    logger.info("[%s] Extract/load sales invoices", target_date)
    sales_inv_raw = save_raw_sales_invoice_lines(extract_sales_invoice_lines_impl(target_date))
    sales_inv_clean = clean_sales_invoice_lines(sales_inv_raw, target_date)
    result['facts']['fact_invoice_sales'] = update_fact_invoice_sales(_read_clean(sales_inv_clean, 'Sales invoice clean'), target_date)

    logger.info("[%s] Extract/load vendor bills", target_date)
    purchases = extract_purchase_invoice_lines_impl(target_date)
    result['extract']['vendor_bill_lines'] = purchases.get('count', len(purchases.get('lines', [])))
    purchases_raw = save_raw_purchase_invoice_lines(purchases)
    purchases_clean = clean_purchase_invoice_lines(purchases_raw, target_date)
    result['facts']['fact_purchases'] = update_fact_purchases(_read_clean(purchases_clean, 'Purchases clean'), target_date)

    logger.info("[%s] Extract/load purchase orders", target_date)
    purchase_orders = extract_purchase_orders_impl(target_date)
    result['extract']['purchase_orders'] = purchase_orders.get('count', len(purchase_orders.get('orders', [])))
    result['extract']['purchase_order_lines'] = len(purchase_orders.get('lines', []))
    purchase_orders_raw = _write_raw_records(
        purchase_orders.get('orders', []), PURCHASE_ORDER_RAW_SCHEMA,
        RAW_PURCHASE_ORDERS_PATH, target_date, 'purchase_orders'
    )
    purchase_order_lines_raw = _write_raw_records(
        purchase_orders.get('lines', []), PURCHASE_ORDER_LINE_RAW_SCHEMA,
        RAW_PURCHASE_ORDER_LINES_PATH, target_date, 'purchase_order_lines'
    )
    purchase_orders_clean = clean_purchase_orders(purchase_orders_raw, target_date)
    purchase_order_lines_clean = clean_purchase_order_lines(purchase_order_lines_raw, target_date)
    result['facts']['fact_purchase_orders'] = update_fact_purchase_orders(
        _read_clean(purchase_orders_clean, 'Purchase orders clean'), target_date
    )
    result['facts']['fact_purchase_order_lines'] = update_fact_purchase_order_lines(
        _read_clean(purchase_order_lines_clean, 'Purchase order lines clean'), target_date
    )

    logger.info("[%s] Extract/load inventory moves", target_date)
    moves_raw = save_raw_inventory_moves(extract_inventory_moves_impl(target_date))
    moves_clean = clean_inventory_moves(moves_raw, target_date)
    result['facts']['fact_inventory_moves'] = update_fact_inventory_moves(_read_clean(moves_clean, 'Inventory moves clean'), target_date)

    logger.info("[%s] Extract/load stock quants", target_date)
    quants_raw = save_raw_stock_quants(extract_stock_quants_impl(target_date))
    quants_clean = clean_stock_quants(quants_raw, target_date)
    result['facts']['fact_stock_on_hand_snapshot'] = update_fact_stock_on_hand_snapshot(
        _read_clean(quants_clean, 'Stock quants clean'), target_date
    )

    logger.info("[%s] Build executive revenue aggregate", target_date)
    result['aggregates']['agg_executive_revenue_daily'] = update_agg_executive_revenue_daily(
        build_executive_aggregates(target_date), target_date
    )

    logger.info("[%s] Build inventory aggregates", target_date)
    inv = build_inventory_aggregates(target_date)
    result['aggregates']['agg_inventory_daily'] = update_agg_inventory_daily(inv['daily'], target_date)
    next_date = (date.fromisoformat(target_date) + timedelta(days=1)).isoformat()
    result['aggregates']['agg_inventory_snapshot_daily'] = update_agg_inventory_snapshot_daily(inv['snapshot'], next_date)

    logger.info("[%s] Build sales aggregates", target_date)
    sales_daily, sales_by_product, sales_by_principal = build_sales_aggregates(target_date)
    result['aggregates']['agg_sales_daily'] = write_partitioned(sales_daily, AGG_SALES_DAILY_PATH, target_date, 'agg_sales_daily')
    result['aggregates']['agg_sales_daily_by_product'] = write_partitioned(
        sales_by_product, AGG_SALES_DAILY_BY_PRODUCT_PATH, target_date, 'agg_sales_daily_by_product'
    )
    result['aggregates']['agg_sales_daily_by_principal'] = write_partitioned(
        sales_by_principal, AGG_SALES_DAILY_BY_PRINCIPAL_PATH, target_date, 'agg_sales_daily_by_principal'
    )

    logger.info("[%s] Build profit/cost materialization", target_date)
    cost_events = build_product_cost_events(target_date)
    result['aggregates']['fact_product_cost_events'] = write_partitioned(
        cost_events, FACT_PRODUCT_COST_EVENTS_PATH, target_date, 'fact_product_cost_events'
    )
    cost_latest = build_product_cost_latest_daily(target_date)
    result['aggregates']['fact_product_cost_latest_daily'] = write_partitioned(
        cost_latest, FACT_PRODUCT_COST_LATEST_DAILY_PATH, target_date, 'fact_product_cost_latest_daily'
    )
    profit_lines = build_sales_lines_profit(target_date)
    result['aggregates']['fact_sales_lines_profit'] = write_partitioned(
        profit_lines, FACT_SALES_LINES_PROFIT_PATH, target_date, 'fact_sales_lines_profit'
    )
    profit_daily, profit_by_product = build_profit_aggregates(profit_lines)
    result['aggregates']['agg_profit_daily'] = write_partitioned(
        profit_daily, AGG_PROFIT_DAILY_PATH, target_date, 'agg_profit_daily'
    )
    result['aggregates']['agg_profit_daily_by_product'] = write_partitioned(
        profit_by_product, AGG_PROFIT_DAILY_BY_PRODUCT_PATH, target_date, 'agg_profit_daily_by_product'
    )

    logger.info("[%s] Build vendor company aggregate", target_date)
    result['aggregates']['agg_vendor_company_daily'] = update_agg_vendor_company_daily(
        build_vendor_company_daily_aggregate(target_date), target_date
    )

    result['status'] = 'success'
    return result


def run_full_range_sync(
    start_date: date | str,
    end_date: date | str,
    *,
    refresh_dimensions_first: bool = True,
    continue_on_error: bool = False,
) -> Dict[str, Any]:
    """Run full sync for every date in a range."""
    if isinstance(start_date, str):
        start_date = date.fromisoformat(start_date)
    if isinstance(end_date, str):
        end_date = date.fromisoformat(end_date)
    if start_date > end_date:
        start_date, end_date = end_date, start_date

    summary: Dict[str, Any] = {
        'start_date': start_date.isoformat(),
        'end_date': end_date.isoformat(),
        'status': 'running',
        'days': [],
        'errors': [],
    }

    if refresh_dimensions_first:
        logger.info("Refreshing dimensions before full range sync %s -> %s", start_date, end_date)
        summary['dimensions'] = refresh_dimensions_incremental([
            'products', 'locations', 'uoms', 'partners', 'users', 'companies', 'lots'
        ])

    for d in iter_dates(start_date, end_date):
        ds = d.isoformat()
        try:
            logger.info("=== Full Odoo sync day %s ===", ds)
            day_result = sync_one_day(ds, refresh_dimensions=False)
            summary['days'].append(day_result)
        except Exception as exc:
            logger.exception("Full sync failed for %s", ds)
            err = {'date': ds, 'error': str(exc)}
            summary['errors'].append(err)
            summary['days'].append({'date': ds, 'status': 'failed', 'errors': [str(exc)]})
            if not continue_on_error:
                summary['status'] = 'failed'
                return summary

    summary['status'] = 'success' if not summary['errors'] else 'partial_failed'
    return summary


def run_full_range_sync_from_target(target: str, **kwargs) -> Dict[str, Any]:
    start, end = parse_date_or_range(target)
    return run_full_range_sync(start, end, **kwargs)
