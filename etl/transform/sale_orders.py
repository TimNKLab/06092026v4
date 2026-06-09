"""Sale order header cleaning transform."""
import logging
import os
from typing import Optional

import polars as pl

from etl.config import CLEAN_SALE_ORDERS_PATH
from etl.io_parquet import atomic_write_parquet
from etl.transform._utils import to_local_datetime

logger = logging.getLogger(__name__)


def clean_sale_orders(raw_file_path: Optional[str], target_date: str) -> Optional[str]:
    """Read raw sale-order parquet, cast types, write clean partition."""
    try:
        if not raw_file_path or not os.path.isfile(raw_file_path):
            logger.warning(f"Invalid file path: {raw_file_path}")
            return None

        df_clean = (
            pl.scan_parquet(raw_file_path)
            .with_columns(
                to_local_datetime('date_order').alias('date'),
                pl.col('order_id', 'partner_id')
                    .cast(pl.Int64, strict=False),
                pl.col('order_ref').cast(pl.Utf8, strict=False),
                pl.col('state').cast(pl.Utf8, strict=False).fill_null(''),
                pl.col('amount_total', 'amount_untaxed', 'amount_tax')
                    .cast(pl.Float64, strict=False).fill_null(0),
            )
            .select([
                'date',
                'order_id',
                'order_ref',
                'partner_id',
                'amount_total',
                'amount_untaxed',
                'amount_tax',
                'state',
            ])
        )

        year, month, day = target_date.split('-')
        clean_path = f'{CLEAN_SALE_ORDERS_PATH}/year={year}/month={month}/day={day}'
        os.makedirs(clean_path, exist_ok=True)

        output_file = f'{clean_path}/sale_orders_clean_{target_date}.parquet'
        atomic_write_parquet(df_clean.collect(streaming=True), output_file)
        logger.info(f"Cleaned sale orders saved to {output_file}")
        return output_file

    except Exception as e:
        logger.error(f"Error cleaning sale orders for {target_date}: {e}", exc_info=True)
        return None
