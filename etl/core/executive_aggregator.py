"""Executive revenue aggregator — daily rollup of POS + Sale Orders.

Revenue source of truth for the Executive Overview dashboard.
- POS revenue = amount_paid (matches Odoo POS dashboard)
- SO revenue  = amount_total (matches Odoo Sales dashboard)
"""
from datetime import date
from typing import Optional, Tuple

import polars as pl

from etl.config import (
    STAR_SCHEMA_PATH,
    FACT_POS_ORDERS_PATH,
    FACT_SALE_ORDERS_PATH,
    AGG_EXECUTIVE_REVENUE_DAILY_PATH,
)
from etl.core.schema import (
    read_parquet_or_empty,
    write_partitioned,
    POS_ORDER_SCHEMA,
    SALE_ORDER_SCHEMA,
    EXECUTIVE_DAILY_SCHEMA,
)


def build_executive_aggregates(target_date: str) -> pl.DataFrame:
    """Build daily executive revenue aggregate for *target_date*."""
    target_dt = date.fromisoformat(target_date)

    pos_partition = (
        f"{FACT_POS_ORDERS_PATH}"
        f"/year={target_dt.year}/month={target_dt.month:02d}/day={target_dt.day:02d}"
    )
    so_partition = (
        f"{FACT_SALE_ORDERS_PATH}"
        f"/year={target_dt.year}/month={target_dt.month:02d}/day={target_dt.day:02d}"
    )

    pos_df = read_parquet_or_empty(pos_partition, POS_ORDER_SCHEMA)
    so_df = read_parquet_or_empty(so_partition, SALE_ORDER_SCHEMA)

    # --- POS aggregate ---
    pos_agg = (
        pos_df.with_columns(pl.lit(target_dt).alias('date'))
        .group_by('date')
        .agg([
            pl.sum('amount_paid').alias('pos_revenue'),
            pl.len().alias('pos_transactions'),
        ])
        if not pos_df.is_empty()
        else pl.DataFrame({
            'date': [target_dt],
            'pos_revenue': [0.0],
            'pos_transactions': [0],
        }, schema={'date': pl.Date, 'pos_revenue': pl.Float64, 'pos_transactions': pl.Int64})
    )

    # --- SO aggregate ---
    so_agg = (
        so_df.with_columns(pl.lit(target_dt).alias('date'))
        .group_by('date')
        .agg([
            pl.sum('amount_total').alias('so_revenue'),
            pl.len().alias('so_transactions'),
        ])
        if not so_df.is_empty()
        else pl.DataFrame({
            'date': [target_dt],
            'so_revenue': [0.0],
            'so_transactions': [0],
        }, schema={'date': pl.Date, 'so_revenue': pl.Float64, 'so_transactions': pl.Int64})
    )

    # --- Combine ---
    combined = pos_agg.join(so_agg, on='date', how='outer_coalesce')
    combined = combined.with_columns([
        pl.col('pos_revenue').fill_null(0),
        pl.col('pos_transactions').fill_null(0),
        pl.col('so_revenue').fill_null(0),
        pl.col('so_transactions').fill_null(0),
    ])

    combined = combined.with_columns([
        (pl.col('pos_revenue') + pl.col('so_revenue')).alias('total_revenue'),
        (pl.col('pos_transactions') + pl.col('so_transactions')).alias('total_transactions'),
    ])

    return combined.select([
        'date', 'pos_revenue', 'pos_transactions',
        'so_revenue', 'so_transactions',
        'total_revenue', 'total_transactions',
    ])
