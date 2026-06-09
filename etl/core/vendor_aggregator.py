"""Vendor company daily aggregation.

Materializes company-level vendor metrics so the Vendor Performance page does
not need to repeatedly join PO headers, PO lines, vendor bills, and partners.

Business rule:
- A vendor contact rolls up to its Odoo commercial partner when available.
- If `commercial_partner_id` is missing, fallback to `parent_partner_id`.
- If both are missing, use the contact/partner itself.
"""

from __future__ import annotations

from datetime import date
import os

import polars as pl

from etl.config import DIM_PARTNERS_FILE, STAR_SCHEMA_PATH
from etl.core.schema import (
    VENDOR_COMPANY_DAILY_SCHEMA,
    partition_path,
    read_parquet_or_empty,
)


PURCHASE_ORDER_SCHEMA = {
    'date': pl.Date,
    'order_id': pl.Int64,
    'order_ref': pl.Utf8,
    'vendor_id': pl.Int64,
    'vendor_commercial_partner_id': pl.Int64,
    'vendor_commercial_partner_name': pl.Utf8,
    'state': pl.Utf8,
    'currency_id': pl.Int64,
}

PURCHASE_ORDER_LINE_SCHEMA = {
    'line_id': pl.Int64,
    'order_id': pl.Int64,
    'product_id': pl.Int64,
    'product_qty': pl.Float64,
    'qty_received': pl.Float64,
    'price_unit': pl.Float64,
    'price_subtotal': pl.Float64,
    'date_planned': pl.Utf8,
}

PURCHASE_BILL_SCHEMA = {
    'date': pl.Datetime,
    'move_id': pl.Int64,
    'move_name': pl.Utf8,
    'vendor_id': pl.Int64,
    'vendor_name': pl.Utf8,
    'vendor_commercial_partner_id': pl.Int64,
    'vendor_commercial_partner_name': pl.Utf8,
    'purchase_order_id': pl.Int64,
    'purchase_order_name': pl.Utf8,
    'move_line_id': pl.Int64,
    'product_id': pl.Int64,
    'price_unit': pl.Float64,
    'actual_price': pl.Float64,
    'quantity': pl.Float64,
    'tax_id': pl.Int64,
    'tax_name': pl.Utf8,
    'tax_ids_json': pl.Utf8,
    'is_free_item': pl.Boolean,
}

PARTNER_SCHEMA = {
    'partner_id': pl.Int64,
    'partner_name': pl.Utf8,
    'partner_ref': pl.Utf8,
    'partner_email': pl.Utf8,
    'partner_phone': pl.Utf8,
    'is_company': pl.Boolean,
    'parent_partner_id': pl.Int64,
    'parent_partner_name': pl.Utf8,
    'commercial_partner_id': pl.Int64,
    'commercial_partner_name': pl.Utf8,
}


def _empty_vendor_agg() -> pl.DataFrame:
    return pl.DataFrame(schema=VENDOR_COMPANY_DAILY_SCHEMA)


def _read_all_parquet_or_empty(path: str, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    if os.path.isdir(path):
        return read_parquet_or_empty(f"{path}/**/*.parquet", schema)
    return pl.DataFrame(schema=schema)


def _ensure_columns(df: pl.DataFrame, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    for name, dtype in schema.items():
        if name not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=dtype).alias(name))
    return df.select([pl.col(name).cast(dtype, strict=False) for name, dtype in schema.items()])


def _non_empty_string_expr(column: str):
    return pl.when(
        pl.col(column).is_not_null() & (pl.col(column).cast(pl.Utf8).str.strip_chars().str.len_chars() > 0)
    ).then(pl.col(column).cast(pl.Utf8)).otherwise(None)


def load_vendor_company_dimension() -> pl.DataFrame:
    """Return mapping from contact-level partner_id to company-level vendor."""
    partners = read_parquet_or_empty(DIM_PARTNERS_FILE, PARTNER_SCHEMA)
    partners = _ensure_columns(partners, PARTNER_SCHEMA)

    if partners.is_empty():
        return pl.DataFrame(schema={
            'partner_id': pl.Int64,
            'vendor_company_id': pl.Int64,
            'vendor_company_name': pl.Utf8,
        })

    partners = partners.with_columns([
        pl.when(pl.col('commercial_partner_id').cast(pl.Int64, strict=False).fill_null(0) > 0)
        .then(pl.col('commercial_partner_id').cast(pl.Int64, strict=False))
        .otherwise(None)
        .alias('commercial_partner_id_clean'),
        pl.when(pl.col('parent_partner_id').cast(pl.Int64, strict=False).fill_null(0) > 0)
        .then(pl.col('parent_partner_id').cast(pl.Int64, strict=False))
        .otherwise(None)
        .alias('parent_partner_id_clean'),
    ])

    commercial_lookup = partners.select([
        pl.col('partner_id').alias('commercial_partner_id_clean'),
        pl.col('partner_name').cast(pl.Utf8).alias('commercial_lookup_name'),
    ]).unique('commercial_partner_id_clean')
    parent_lookup = partners.select([
        pl.col('partner_id').alias('parent_partner_id_clean'),
        pl.col('partner_name').cast(pl.Utf8).alias('parent_lookup_name'),
    ]).unique('parent_partner_id_clean')

    mapped = partners.join(commercial_lookup, on='commercial_partner_id_clean', how='left')
    mapped = mapped.join(parent_lookup, on='parent_partner_id_clean', how='left')

    mapped = mapped.with_columns([
        pl.coalesce([
            pl.col('commercial_partner_id_clean'),
            pl.col('parent_partner_id_clean'),
            pl.col('partner_id').cast(pl.Int64, strict=False),
        ]).alias('vendor_company_id'),
        pl.coalesce([
            _non_empty_string_expr('commercial_partner_name'),
            _non_empty_string_expr('commercial_lookup_name'),
            _non_empty_string_expr('parent_partner_name'),
            _non_empty_string_expr('parent_lookup_name'),
            _non_empty_string_expr('partner_name'),
        ]).alias('vendor_company_name'),
    ])

    return mapped.select([
        pl.col('partner_id').cast(pl.Int64, strict=False),
        pl.col('vendor_company_id').cast(pl.Int64, strict=False),
        pl.col('vendor_company_name').cast(pl.Utf8),
    ]).drop_nulls(subset=['partner_id']).unique('partner_id')


def build_vendor_company_daily_aggregate(target_date: str) -> pl.DataFrame:
    """Build one daily aggregate partition at company-vendor grain."""
    target_dt = date.fromisoformat(target_date)
    po_path = partition_path(f'{STAR_SCHEMA_PATH}/fact_purchase_orders', target_date)
    line_path = partition_path(f'{STAR_SCHEMA_PATH}/fact_purchase_order_lines', target_date)
    bills_path = f'{STAR_SCHEMA_PATH}/fact_purchases'

    orders = read_parquet_or_empty(po_path, PURCHASE_ORDER_SCHEMA)
    orders = _ensure_columns(orders, PURCHASE_ORDER_SCHEMA)
    if orders.is_empty():
        return _empty_vendor_agg()

    lines = read_parquet_or_empty(line_path, PURCHASE_ORDER_LINE_SCHEMA)
    lines = _ensure_columns(lines, PURCHASE_ORDER_LINE_SCHEMA)
    bills = _read_all_parquet_or_empty(bills_path, PURCHASE_BILL_SCHEMA)
    bills = _ensure_columns(bills, PURCHASE_BILL_SCHEMA)
    vendor_dim = load_vendor_company_dimension()

    orders = orders.select([
        pl.lit(target_dt).alias('date'),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0).alias('order_id'),
        pl.col('vendor_id').cast(pl.Int64, strict=False).fill_null(0).alias('vendor_id'),
        pl.col('vendor_commercial_partner_id').cast(pl.Int64, strict=False).alias('order_vendor_commercial_partner_id'),
        pl.col('vendor_commercial_partner_name').cast(pl.Utf8, strict=False).alias('order_vendor_commercial_partner_name'),
    ]).filter(pl.col('order_id') > 0)

    po_lines = lines.select([
        pl.col('line_id').cast(pl.Int64, strict=False).alias('line_id'),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0).alias('order_id'),
        pl.col('product_qty').cast(pl.Float64, strict=False).fill_null(0).alias('product_qty'),
        pl.col('qty_received').cast(pl.Float64, strict=False).fill_null(0).alias('qty_received'),
        pl.col('price_subtotal').cast(pl.Float64, strict=False).fill_null(0).alias('price_subtotal'),
    ]).filter(pl.col('order_id') > 0)

    po_join = orders.join(po_lines, on='order_id', how='left')
    po_join = po_join.join(vendor_dim, left_on='vendor_id', right_on='partner_id', how='left')
    po_join = po_join.with_columns([
        pl.coalesce([
            pl.col('order_vendor_commercial_partner_id'),
            pl.col('vendor_company_id'),
            pl.col('vendor_id'),
        ]).cast(pl.Int64).alias('vendor_company_id'),
        pl.coalesce([
            _non_empty_string_expr('order_vendor_commercial_partner_name'),
            _non_empty_string_expr('vendor_company_name'),
            pl.concat_str([pl.lit('Vendor '), pl.col('vendor_id').cast(pl.Utf8)]),
        ]).alias('vendor_company_name'),
        pl.col('line_id').is_not_null().cast(pl.Int64).alias('_line_present'),
    ])

    po_agg = po_join.group_by(['date', 'vendor_company_id', 'vendor_company_name']).agg([
        pl.col('order_id').n_unique().alias('po_count'),
        pl.sum('_line_present').alias('po_line_count'),
        pl.sum('price_subtotal').alias('total_po_value'),
        pl.sum('product_qty').alias('total_ordered_qty'),
        pl.sum('qty_received').alias('total_received_qty'),
    ])

    if bills.is_empty():
        bill_agg = pl.DataFrame(schema={
            'date': pl.Date,
            'vendor_company_id': pl.Int64,
            'bill_count': pl.Int64,
            'total_bill_value': pl.Float64,
        })
        lead_agg = pl.DataFrame(schema={
            'date': pl.Date,
            'vendor_company_id': pl.Int64,
            'lead_time_days_sum': pl.Float64,
            'lead_time_po_count': pl.Int64,
        })
    else:
        bills_norm = bills.select([
            pl.col('date').cast(pl.Date, strict=False).alias('bill_date'),
            pl.col('move_id').cast(pl.Int64, strict=False).fill_null(0).alias('move_id'),
            pl.col('purchase_order_id').cast(pl.Int64, strict=False).fill_null(0).alias('purchase_order_id'),
            pl.col('vendor_id').cast(pl.Int64, strict=False).alias('bill_vendor_id'),
            pl.col('vendor_commercial_partner_id').cast(pl.Int64, strict=False).alias('bill_vendor_commercial_partner_id'),
            pl.col('vendor_commercial_partner_name').cast(pl.Utf8, strict=False).alias('bill_vendor_commercial_partner_name'),
            (pl.col('actual_price').cast(pl.Float64, strict=False).fill_null(0) *
             pl.col('quantity').cast(pl.Float64, strict=False).fill_null(0)).alias('bill_value'),
        ]).filter(pl.col('purchase_order_id') > 0)

        bill_join = bills_norm.join(
            orders.rename({'order_id': 'purchase_order_id', 'vendor_id': 'po_vendor_id'}),
            on='purchase_order_id',
            how='inner',
        )
        bill_join = bill_join.with_columns(
            pl.coalesce([pl.col('bill_vendor_id'), pl.col('po_vendor_id')]).cast(pl.Int64).alias('vendor_id')
        ).join(vendor_dim, left_on='vendor_id', right_on='partner_id', how='left')
        bill_join = bill_join.with_columns([
            pl.coalesce([
                pl.col('bill_vendor_commercial_partner_id'),
                pl.col('order_vendor_commercial_partner_id'),
                pl.col('vendor_company_id'),
                pl.col('vendor_id'),
            ]).cast(pl.Int64).alias('vendor_company_id'),
            (pl.col('bill_date') - pl.col('date')).dt.total_days().cast(pl.Float64).alias('lead_time_days'),
        ])

        bill_agg = bill_join.group_by(['date', 'vendor_company_id']).agg([
            pl.col('move_id').n_unique().alias('bill_count'),
            pl.sum('bill_value').alias('total_bill_value'),
        ])

        po_lead = bill_join.group_by(['date', 'vendor_company_id', 'purchase_order_id']).agg(
            pl.min('lead_time_days').alias('lead_time_days')
        )
        lead_agg = po_lead.group_by(['date', 'vendor_company_id']).agg([
            pl.sum('lead_time_days').alias('lead_time_days_sum'),
            pl.len().alias('lead_time_po_count'),
        ])

    result = po_agg.join(bill_agg, on=['date', 'vendor_company_id'], how='left')
    result = result.join(lead_agg, on=['date', 'vendor_company_id'], how='left')
    result = result.with_columns([
        pl.col('po_count').cast(pl.Int64).fill_null(0),
        pl.col('po_line_count').cast(pl.Int64).fill_null(0),
        pl.col('total_po_value').cast(pl.Float64).fill_null(0),
        pl.col('total_ordered_qty').cast(pl.Float64).fill_null(0),
        pl.col('total_received_qty').cast(pl.Float64).fill_null(0),
        pl.col('bill_count').cast(pl.Int64).fill_null(0),
        pl.col('total_bill_value').cast(pl.Float64).fill_null(0),
        pl.col('lead_time_days_sum').cast(pl.Float64).fill_null(0),
        pl.col('lead_time_po_count').cast(pl.Int64).fill_null(0),
    ])

    return result.select(list(VENDOR_COMPANY_DAILY_SCHEMA.keys()))
