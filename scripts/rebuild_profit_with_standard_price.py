"""Rebuild profit fact & aggregates for PoC week using standard_price fallback.

Reads existing fact_sales + fact_invoice_sales, joins with
fact_product_costs_unified (which includes standard_price fallback),
writes updated fact_sales_lines_profit, agg_profit_daily, agg_profit_daily_by_product.

Usage: python scripts/rebuild_profit_with_standard_price.py
"""
import os
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
os.environ['DATA_LAKE_ROOT'] = os.path.join(REPO_ROOT, 'data-lake')
sys.path.insert(0, REPO_ROOT)

from datetime import date, timedelta
import pandas as pd
import duckdb

from services.duckdb_connector import _query_conn

STAR_SCHEMA = os.path.join(os.environ['DATA_LAKE_ROOT'], 'star-schema')

def rebuild_for_day(target_date: date):
    target_str = target_date.isoformat()
    y, m, d = target_date.year, f'{target_date.month:02d}', f'{target_date.day:02d}'

    pos_glob = f"{STAR_SCHEMA}/fact_sales/year={y}/month={m}/day={d}/*.parquet"
    inv_glob = f"{STAR_SCHEMA}/fact_invoice_sales/year={y}/month={m}/day={d}/*.parquet"

    pos_exists = any(os.scandir(os.path.dirname(pos_glob))) if os.path.exists(os.path.dirname(pos_glob)) else False
    inv_exists = any(os.scandir(os.path.dirname(inv_glob))) if os.path.exists(os.path.dirname(inv_glob)) else False

    with _query_conn() as conn:
        # Build sales lines from POS + invoice
        parts = []
        if pos_exists:
            parts.append(f"""
            SELECT
                DATE '{target_str}' AS date,
                order_id AS txn_id,
                line_id,
                product_id,
                quantity,
                revenue AS revenue_tax_in
            FROM read_parquet('{pos_glob}', union_by_name=true, hive_partitioning=1, filename=true)
            WHERE order_ref IS NULL OR order_ref != '/'
            """)
        if inv_exists:
            parts.append(f"""
            SELECT
                DATE '{target_str}' AS date,
                move_id AS txn_id,
                move_line_id AS line_id,
                product_id,
                quantity,
                price_unit * quantity * CASE
                    WHEN tax_id IN (5, 2) THEN 1.0
                    WHEN tax_id IN (7, 6) THEN 1.11
                    ELSE 1.0
                END AS revenue_tax_in
            FROM read_parquet('{inv_glob}', union_by_name=true, hive_partitioning=1, filename=true)
            WHERE move_name IS NULL OR move_name != '/'
            """)
        union_sql = " UNION ALL ".join(parts) if parts else "SELECT DATE '{}' AS date, 0::BIGINT AS txn_id, 0::BIGINT AS line_id, 0::BIGINT AS product_id, 0::DOUBLE AS quantity, 0::DOUBLE AS revenue_tax_in WHERE FALSE".format(target_str)

        conn.execute(f"CREATE OR REPLACE TEMPORARY TABLE _sales_lines AS {union_sql}")

        # Compute cost as-of target_date (latest cost <= target_date, with standard_price fallback)
        conn.execute(f"""
            CREATE OR REPLACE TEMPORARY TABLE _costs_as_of AS
            SELECT product_id, cost_unit_tax_in, source_tax_id, cost_source
            FROM (
                SELECT product_id, cost_unit_tax_in, source_tax_id, cost_source,
                       ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY priority ASC, effective_date DESC) AS rn
                FROM (
                    SELECT product_id, cost_unit_tax_in, source_tax_id, 'latest_purchase' AS cost_source, 1 AS priority, date AS effective_date
                    FROM fact_product_cost_latest_daily
                    WHERE cost_unit_tax_in > 0 AND date <= '{target_str}'
                    UNION ALL
                    SELECT p.product_id, COALESCE(TRY_CAST(p.standard_price AS DOUBLE), 0) AS cost_unit_tax_in,
                           0 AS source_tax_id, 'standard_price' AS cost_source, 2 AS priority, DATE '2025-02-10' AS effective_date
                    FROM dim_products p
                    WHERE COALESCE(TRY_CAST(p.standard_price AS DOUBLE), 0) > 0
                    UNION ALL
                    SELECT product_id, cost_unit_tax_in, source_tax_id, cost_source, priority, effective_date
                    FROM fact_product_legacy_costs
                    WHERE is_active = TRUE AND cost_unit_tax_in > 0 AND effective_date <= '{target_str}'
                )
            ) WHERE rn = 1
        """)

        # Join with costs as-of date
        conn.execute(f"""
            CREATE OR REPLACE TEMPORARY TABLE _profit_lines AS
            SELECT
                s.date,
                s.txn_id,
                s.line_id,
                s.product_id,
                s.quantity,
                s.revenue_tax_in,
                COALESCE(c.cost_unit_tax_in, 0) AS cost_unit_tax_in,
                COALESCE(c.cost_unit_tax_in, 0) * s.quantity AS cogs_tax_in,
                s.revenue_tax_in - COALESCE(c.cost_unit_tax_in, 0) * s.quantity AS gross_profit,
                0 AS source_cost_move_id,
                COALESCE(c.source_tax_id, 0) AS source_cost_tax_id
            FROM _sales_lines s
            LEFT JOIN _costs_as_of c ON s.product_id = c.product_id
        """)

        # Write fact_sales_lines_profit
        out_slp = f"{STAR_SCHEMA}/fact_sales_lines_profit/year={y}/month={m}/day={d}"
        os.makedirs(out_slp, exist_ok=True)
        conn.execute(f"""
            COPY (SELECT * FROM _profit_lines)
            TO '{out_slp}/fact_sales_lines_profit_{target_str}.parquet'
            (FORMAT PARQUET)
        """)

        # Aggregate daily
        conn.execute("""
            CREATE OR REPLACE TEMPORARY TABLE _agg_daily AS
            SELECT
                date,
                SUM(revenue_tax_in) AS revenue_tax_in,
                SUM(cogs_tax_in) AS cogs_tax_in,
                SUM(gross_profit) AS gross_profit,
                SUM(quantity) AS quantity,
                COUNT(DISTINCT txn_id) AS transactions,
                COUNT(*) AS lines
            FROM _profit_lines
            GROUP BY date
        """)
        out_apd = f"{STAR_SCHEMA}/agg_profit_daily/year={y}/month={m}/day={d}"
        os.makedirs(out_apd, exist_ok=True)
        conn.execute(f"""
            COPY (SELECT * FROM _agg_daily)
            TO '{out_apd}/agg_profit_daily_{target_str}.parquet'
            (FORMAT PARQUET)
        """)

        # Aggregate by product
        conn.execute("""
            CREATE OR REPLACE TEMPORARY TABLE _agg_by_product AS
            SELECT
                date,
                product_id,
                SUM(revenue_tax_in) AS revenue_tax_in,
                SUM(cogs_tax_in) AS cogs_tax_in,
                SUM(gross_profit) AS gross_profit,
                SUM(quantity) AS quantity,
                COUNT(*) AS lines
            FROM _profit_lines
            GROUP BY date, product_id
        """)
        out_abp = f"{STAR_SCHEMA}/agg_profit_daily_by_product/year={y}/month={m}/day={d}"
        os.makedirs(out_abp, exist_ok=True)
        conn.execute(f"""
            COPY (SELECT * FROM _agg_by_product)
            TO '{out_abp}/agg_profit_daily_by_product_{target_str}.parquet'
            (FORMAT PARQUET)
        """)

    print(f"  {target_str}: profit_lines written, daily agg written, by-product agg written")


def main():
    start = date(2025, 2, 10)
    end = date(2025, 2, 16)
    print(f"Rebuilding profit tables for {start} → {end} ...")
    for i in range((end - start).days + 1):
        d = start + timedelta(days=i)
        rebuild_for_day(d)
    print("Done.")


if __name__ == '__main__':
    main()
