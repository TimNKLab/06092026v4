"""Purchase order cleaning transform."""
import logging
import os
from typing import Optional

import polars as pl

from etl.config import CLEAN_PURCHASE_ORDERS_PATH, CLEAN_PURCHASE_ORDER_LINES_PATH
from etl.io_parquet import atomic_write_parquet
from etl.transform._utils import to_local_datetime

logger = logging.getLogger(__name__)


def clean_purchase_orders(raw_orders_path: Optional[str], target_date: str) -> Optional[str]:
    """Read raw purchase-order parquet, cast types, write clean partition."""
    try:
        if not raw_orders_path or not os.path.isfile(raw_orders_path):
            logger.warning(f"Invalid file path: {raw_orders_path}")
            return None

        df_clean = (
            pl.scan_parquet(raw_orders_path)
            .with_columns(
                to_local_datetime('date_approve').alias('date'),
                pl.col('order_id', 'vendor_id', 'currency_id')
                    .cast(pl.Int64, strict=False),
                pl.col('order_ref').cast(pl.Utf8, strict=False),
                pl.col('state').cast(pl.Utf8, strict=False).fill_null(''),
            )
            .select([
                'date',
                'order_id',
                'order_ref',
                'vendor_id',
                'state',
                'currency_id',
            ])
        )

        year, month, day = target_date.split('-')
        clean_path = f'{CLEAN_PURCHASE_ORDERS_PATH}/year={year}/month={month}/day={day}'
        os.makedirs(clean_path, exist_ok=True)

        output_file = f'{clean_path}/purchase_orders_clean_{target_date}.parquet'
        atomic_write_parquet(df_clean.collect(streaming=True), output_file)
        logger.info(f"Cleaned purchase orders saved to {output_file}")
        return output_file

    except Exception as e:
        logger.error(f"Error cleaning purchase orders for {target_date}: {e}", exc_info=True)
        return None


def clean_purchase_order_lines(raw_lines_path: Optional[str], target_date: str) -> Optional[str]:
    """Read raw purchase-order-line parquet, cast types, write clean partition."""
    try:
        if not raw_lines_path or not os.path.isfile(raw_lines_path):
            logger.warning(f"Invalid file path: {raw_lines_path}")
            return None

        df_clean = (
            pl.scan_parquet(raw_lines_path)
            .with_columns(
                pl.col('line_id', 'order_id', 'product_id')
                    .cast(pl.Int64, strict=False),
                pl.col('product_qty', 'qty_received', 'price_unit', 'price_subtotal')
                    .cast(pl.Float64, strict=False).fill_null(0),
                pl.col('date_planned').cast(pl.Utf8, strict=False),
            )
            .select([
                'line_id',
                'order_id',
                'product_id',
                'product_qty',
                'qty_received',
                'price_unit',
                'price_subtotal',
                'date_planned',
            ])
        )

        year, month, day = target_date.split('-')
        clean_path = f'{CLEAN_PURCHASE_ORDER_LINES_PATH}/year={year}/month={month}/day={day}'
        os.makedirs(clean_path, exist_ok=True)

        output_file = f'{clean_path}/purchase_order_lines_clean_{target_date}.parquet'
        atomic_write_parquet(df_clean.collect(streaming=True), output_file)
        logger.info(f"Cleaned purchase order lines saved to {output_file}")
        return output_file

    except Exception as e:
        logger.error(f"Error cleaning purchase order lines for {target_date}: {e}", exc_info=True)
        return None
