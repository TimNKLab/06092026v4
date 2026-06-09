"""Star-schema persistence layer.
Writes cleaned and transformed data into final fact tables.
"""
import os  
from typing import Optional  
  
import polars as pl  
  
from etl.config import STAR_SCHEMA_PATH, DIM_PARTNERS_FILE  
from etl.io_parquet import atomic_write_parquet  
from etl.transform._utils import to_local_datetime  


def _load_partner_commercial_map() -> pl.DataFrame:
    """Map contact-level partner_id to commercial/company partner_id.

    Facts keep `vendor_id` as the raw Odoo partner_id and add
    `vendor_commercial_partner_id` so analytics never have to group by
    vendor/contact names.
    """
    schema = {
        'partner_id': pl.Int64,
        'partner_name': pl.Utf8,
        'parent_partner_id': pl.Int64,
        'parent_partner_name': pl.Utf8,
        'commercial_partner_id': pl.Int64,
        'commercial_partner_name': pl.Utf8,
    }
    if not os.path.isfile(DIM_PARTNERS_FILE):
        return pl.DataFrame(schema={
            'vendor_id': pl.Int64,
            'vendor_commercial_partner_id': pl.Int64,
            'vendor_commercial_partner_name': pl.Utf8,
        })

    try:
        partners = pl.read_parquet(DIM_PARTNERS_FILE)
        for col, dtype in schema.items():
            if col not in partners.columns:
                partners = partners.with_columns(pl.lit(None, dtype=dtype).alias(col))
        partners = partners.select([pl.col(c).cast(t, strict=False) for c, t in schema.items()])

        commercial_names = partners.select([
            pl.col('partner_id').alias('commercial_lookup_id'),
            pl.col('partner_name').alias('commercial_lookup_name'),
        ]).unique('commercial_lookup_id')
        parent_names = partners.select([
            pl.col('partner_id').alias('parent_lookup_id'),
            pl.col('partner_name').alias('parent_lookup_name'),
        ]).unique('parent_lookup_id')

        partners = partners.with_columns([
            pl.when(pl.col('commercial_partner_id').fill_null(0) > 0).then(pl.col('commercial_partner_id')).otherwise(None).alias('commercial_lookup_id'),
            pl.when(pl.col('parent_partner_id').fill_null(0) > 0).then(pl.col('parent_partner_id')).otherwise(None).alias('parent_lookup_id'),
        ]).join(commercial_names, on='commercial_lookup_id', how='left').join(parent_names, on='parent_lookup_id', how='left')

        def non_empty(col):
            return pl.when(pl.col(col).is_not_null() & (pl.col(col).cast(pl.Utf8).str.strip_chars().str.len_chars() > 0)).then(pl.col(col).cast(pl.Utf8)).otherwise(None)

        return partners.with_columns([
            pl.coalesce([
                pl.col('commercial_partner_id'),
                pl.col('parent_partner_id'),
                pl.col('partner_id'),
            ]).cast(pl.Int64).alias('vendor_commercial_partner_id'),
            pl.coalesce([
                non_empty('commercial_partner_name'),
                non_empty('commercial_lookup_name'),
                non_empty('parent_partner_name'),
                non_empty('parent_lookup_name'),
                non_empty('partner_name'),
            ]).alias('vendor_commercial_partner_name'),
        ]).select([
            pl.col('partner_id').alias('vendor_id'),
            'vendor_commercial_partner_id',
            'vendor_commercial_partner_name',
        ]).drop_nulls(subset=['vendor_id']).unique('vendor_id')
    except Exception:
        return pl.DataFrame(schema={
            'vendor_id': pl.Int64,
            'vendor_commercial_partner_id': pl.Int64,
            'vendor_commercial_partner_name': pl.Utf8,
        })


def _add_vendor_commercial_columns(fact_df: pl.DataFrame) -> pl.DataFrame:
    if 'vendor_id' not in fact_df.columns:
        return fact_df
    mapping = _load_partner_commercial_map()
    fact_df = fact_df.with_columns(pl.col('vendor_id').cast(pl.Int64, strict=False).fill_null(0))
    if not mapping.is_empty():
        fact_df = fact_df.join(mapping, on='vendor_id', how='left')
    else:
        fact_df = fact_df.with_columns([
            pl.lit(None, dtype=pl.Int64).alias('vendor_commercial_partner_id'),
            pl.lit(None, dtype=pl.Utf8).alias('vendor_commercial_partner_name'),
        ])
    return fact_df.with_columns([
        pl.coalesce([pl.col('vendor_commercial_partner_id'), pl.col('vendor_id')]).cast(pl.Int64).alias('vendor_commercial_partner_id'),
        pl.coalesce([
            pl.col('vendor_commercial_partner_name').cast(pl.Utf8, strict=False),
            pl.lit('Vendor ') + pl.col('vendor_id').cast(pl.Utf8),
        ]).alias('vendor_commercial_partner_name'),
    ])
  
  
def update_fact_inventory_moves(df: pl.DataFrame, target_date: str) -> str:  
    """Write cleaned inventory moves to the star-schema."""  
    fact_path = f'{STAR_SCHEMA_PATH}/fact_inventory_moves'  
    year, month, day = target_date.split('-')  
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'  
    os.makedirs(fact_partition, exist_ok=True)  
  
    fact_output = f'{fact_partition}/fact_inventory_moves_{target_date}.parquet'  
    atomic_write_parquet(df, fact_output)  
    return fact_output  
  
  
def update_fact_sales_pos(df: pl.DataFrame, target_date: str) -> str:  
    """Write cleaned POS sales to the star-schema."""  
    if 'date' not in df.columns and 'order_date' in df.columns:  
        df = df.with_columns(to_local_datetime('order_date').alias('date'))  
    # Backward-compatible guard: older clean POS partitions did not include
    # discount_amount, while fact_sales now preserves it for Discount Impact.
    if 'discount_amount' not in df.columns:
        df = df.with_columns(pl.lit(0.0).alias('discount_amount'))
  
    fact_df = df.select([
        pl.col('date'),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('order_ref').cast(pl.Utf8, strict=False).fill_null(''),
        pl.col('pos_config_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('cashier_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('customer_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('payment_method_ids').cast(pl.Utf8, strict=False).fill_null('[]'),
        pl.col('line_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('product_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('quantity').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('discount_amount').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('revenue').cast(pl.Float64, strict=False).fill_null(0),
    ])
  
    fact_path = f'{STAR_SCHEMA_PATH}/fact_sales'  
    year, month, day = target_date.split('-')  
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'  
    os.makedirs(fact_partition, exist_ok=True)  
  
    fact_output = f'{fact_partition}/fact_sales_{target_date}.parquet'  
    atomic_write_parquet(fact_df, fact_output)  
    return fact_output  
  
  
def update_fact_invoice_sales(df: pl.DataFrame, target_date: str) -> str:  
    """Write cleaned invoice sales to the star-schema."""  
    fact_df = df.select([  
        pl.col('date'),  
        pl.col('move_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('move_name').cast(pl.Utf8, strict=False).fill_null(''),  
        pl.col('customer_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('customer_name').cast(pl.Utf8, strict=False).fill_null(''),  
        pl.col('move_line_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('product_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('price_unit').cast(pl.Float64, strict=False).fill_null(0),  
        pl.col('quantity').cast(pl.Float64, strict=False).fill_null(0),  
        pl.col('tax_id').cast(pl.Int64, strict=False),  
        pl.col('tax_ids_json').cast(pl.Utf8, strict=False).fill_null('[]'),  
        pl.lit(False).alias('is_free_item'),  
    ])  
  
    fact_path = f'{STAR_SCHEMA_PATH}/fact_invoice_sales'  
    year, month, day = target_date.split('-')  
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'  
    os.makedirs(fact_partition, exist_ok=True)  
  
    fact_output = f'{fact_partition}/fact_invoice_sales_{target_date}.parquet'  
    atomic_write_parquet(fact_df, fact_output)  
    return fact_output  
  
  
def update_fact_purchases(df: pl.DataFrame, target_date: str) -> str:  
    """Write cleaned purchase invoices to the star-schema."""  
    fact_df = df.select([  
        pl.col('date'),  
        pl.col('move_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('move_name').cast(pl.Utf8, strict=False).fill_null(''),  
        pl.col('vendor_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('vendor_name').cast(pl.Utf8, strict=False).fill_null(''),  
        pl.col('purchase_order_id').cast(pl.Int64, strict=False),  
        pl.col('purchase_order_name').cast(pl.Utf8, strict=False).fill_null(''),  
        pl.col('move_line_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('product_id').cast(pl.Int64, strict=False).fill_null(0),  
        pl.col('price_unit').cast(pl.Float64, strict=False).fill_null(0),  
        pl.col('actual_price').cast(pl.Float64, strict=False).fill_null(0),  
        pl.col('quantity').cast(pl.Float64, strict=False).fill_null(0),  
        pl.col('tax_id').cast(pl.Int64, strict=False),  
        pl.lit('').alias('tax_name'),  
        pl.col('tax_ids_json').cast(pl.Utf8, strict=False).fill_null('[]'),  
        pl.lit(False).alias('is_free_item'),  
    ])
    fact_df = _add_vendor_commercial_columns(fact_df)  
  
    fact_path = f'{STAR_SCHEMA_PATH}/fact_purchases'  
    year, month, day = target_date.split('-')  
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'  
    os.makedirs(fact_partition, exist_ok=True)  
  
    fact_output = f'{fact_partition}/fact_purchases_{target_date}.parquet'  
    atomic_write_parquet(fact_df, fact_output)  
    return fact_output  
  
  
def update_fact_stock_on_hand_snapshot(df: pl.DataFrame, target_date: str) -> str:
    """Write cleaned stock snapshots to the star-schema."""
    fact_df = df.select([
        'snapshot_date', 'quant_id', 'product_id', 'location_id',
        'lot_id', 'owner_id', 'company_id', 'quantity', 'reserved_quantity',
    ])

    fact_path = f'{STAR_SCHEMA_PATH}/fact_stock_on_hand_snapshot'
    year, month, day = target_date.split('-')
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/fact_stock_on_hand_snapshot_{target_date}.parquet'
    atomic_write_parquet(fact_df, fact_output)
    return fact_output


def update_fact_purchase_orders(df: pl.DataFrame, target_date: str) -> str:
    """Write cleaned purchase order headers to the star-schema."""
    if 'date' not in df.columns and 'date_approve' in df.columns:
        df = df.with_columns(to_local_datetime('date_approve').alias('date'))

    fact_df = df.select([
        pl.col('date'),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('order_ref').cast(pl.Utf8, strict=False).fill_null(''),
        pl.col('vendor_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('state').cast(pl.Utf8, strict=False).fill_null(''),
        pl.col('currency_id').cast(pl.Int64, strict=False).fill_null(0),
    ])
    fact_df = _add_vendor_commercial_columns(fact_df)

    fact_path = f'{STAR_SCHEMA_PATH}/fact_purchase_orders'
    year, month, day = target_date.split('-')
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/fact_purchase_orders_{target_date}.parquet'
    atomic_write_parquet(fact_df, fact_output)
    return fact_output


def update_fact_purchase_order_lines(df: pl.DataFrame, target_date: str) -> str:
    """Write cleaned purchase order lines to the star-schema."""
    fact_df = df.select([
        pl.col('line_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('product_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('product_qty').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('qty_received').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('price_unit').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('price_subtotal').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('date_planned').cast(pl.Utf8, strict=False).fill_null(''),
    ])

    fact_path = f'{STAR_SCHEMA_PATH}/fact_purchase_order_lines'
    year, month, day = target_date.split('-')
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/fact_purchase_order_lines_{target_date}.parquet'
    atomic_write_parquet(fact_df, fact_output)
    return fact_output


def update_fact_pos_orders(df: pl.DataFrame, target_date: str) -> str:
    """Write cleaned POS order headers to the star-schema."""
    fact_df = df.select([
        pl.col('date'),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('order_ref').cast(pl.Utf8, strict=False).fill_null(''),
        pl.col('pos_config_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('cashier_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('customer_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('amount_total').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('amount_paid').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('amount_tax').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('amount_return').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('state').cast(pl.Utf8, strict=False).fill_null(''),
        pl.col('payment_method_ids').cast(pl.Utf8, strict=False).fill_null('[]'),
    ])

    fact_path = f'{STAR_SCHEMA_PATH}/fact_pos_orders'
    year, month, day = target_date.split('-')
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/fact_pos_orders_{target_date}.parquet'
    atomic_write_parquet(fact_df, fact_output)
    return fact_output


def update_fact_sale_orders(df: pl.DataFrame, target_date: str) -> str:
    """Write cleaned sale order headers to the star-schema."""
    fact_df = df.select([
        pl.col('date'),
        pl.col('order_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('order_ref').cast(pl.Utf8, strict=False).fill_null(''),
        pl.col('partner_id').cast(pl.Int64, strict=False).fill_null(0),
        pl.col('amount_total').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('amount_untaxed').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('amount_tax').cast(pl.Float64, strict=False).fill_null(0),
        pl.col('state').cast(pl.Utf8, strict=False).fill_null(''),
    ])

    fact_path = f'{STAR_SCHEMA_PATH}/fact_sale_orders'
    year, month, day = target_date.split('-')
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/fact_sale_orders_{target_date}.parquet'
    atomic_write_parquet(fact_df, fact_output)
    return fact_output


def update_agg_executive_revenue_daily(df: pl.DataFrame, target_date: str) -> str:
    """Write executive daily revenue aggregate to the star-schema."""
    fact_path = f'{STAR_SCHEMA_PATH}/agg_executive_revenue_daily'
    year, month, day = target_date.split('-')
    fact_partition = f'{fact_path}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/agg_executive_revenue_daily_{target_date}.parquet'
    atomic_write_parquet(df, fact_output)
    return fact_output


def update_agg_inventory_daily(df: pl.DataFrame, target_date: str) -> str:
    """Write per-product daily inventory in/out/net aggregate to the star-schema."""
    from etl.config import AGG_INVENTORY_DAILY_PATH
    year, month, day = target_date.split('-')
    fact_partition = f'{AGG_INVENTORY_DAILY_PATH}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/agg_inventory_daily_{target_date}.parquet'
    atomic_write_parquet(df, fact_output)
    return fact_output


def update_agg_inventory_snapshot_daily(df: pl.DataFrame, target_date: str) -> str:
    """Write rolling daily inventory snapshot to the star-schema."""
    from etl.config import AGG_INVENTORY_SNAPSHOT_DAILY_PATH
    year, month, day = target_date.split('-')
    fact_partition = f'{AGG_INVENTORY_SNAPSHOT_DAILY_PATH}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/agg_inventory_snapshot_daily_{target_date}.parquet'
    atomic_write_parquet(df, fact_output)
    return fact_output


def update_agg_vendor_company_daily(df: pl.DataFrame, target_date: str) -> str:
    """Write company-level daily vendor aggregate to the star-schema."""
    from etl.config import AGG_VENDOR_COMPANY_DAILY_PATH
    year, month, day = target_date.split('-')
    fact_partition = f'{AGG_VENDOR_COMPANY_DAILY_PATH}/year={year}/month={month}/day={day}'
    os.makedirs(fact_partition, exist_ok=True)

    fact_output = f'{fact_partition}/agg_vendor_company_daily_{target_date}.parquet'
    atomic_write_parquet(df, fact_output)
    return fact_output
