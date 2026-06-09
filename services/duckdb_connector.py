"""DuckDB in-memory connector for Dashboard queries.

Reads Parquet files directly via DuckDB :memory: connections.
No disk-backed DB, no singleton, no file-lock conflicts.
Every query gets a fresh connection with views pre-created.
Connections are automatically closed after each query via context manager.
"""
import os
import logging
import time
from contextlib import contextmanager
from datetime import date, timedelta
from typing import Dict, Optional

import duckdb
import pandas as pd

logger = logging.getLogger(__name__)

DATA_LAKE_ROOT = os.environ.get('DATA_LAKE_ROOT', '/data-lake')


# ---------------------------------------------------------------------------
# Connection Factory
# ---------------------------------------------------------------------------

def get_duckdb_connection():
    """Return a fresh in-memory DuckDB connection with views over Parquet."""
    conn = duckdb.connect(database=':memory:')
    conn.execute("SET threads = 4")
    conn.execute("SET memory_limit = '2GB'")
    _create_views(conn)
    return conn


def ensure_duckdb_view_groups(groups: set):
    """No-op stub: all views are already created in every fresh connection."""
    pass


@contextmanager
def _query_conn():
    """Context manager that provides a DuckDB connection and ensures it's closed."""
    conn = get_duckdb_connection()
    try:
        yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# View Creation
# ---------------------------------------------------------------------------

def _gp(sub):
    """Helper: build star-schema path for a given sub-directory/file."""
    return DATA_LAKE_ROOT + '/star-schema/' + sub


def _try_create_view(conn, name, sql):
    """Create a view; fallback to empty if Parquet is missing."""
    try:
        conn.execute("CREATE OR REPLACE VIEW " + name + " AS " + sql)
    except Exception as exc:
        msg = str(exc)
        # SILENCE BOOTSTRAP NOISE: Don't log if the error is just missing files
        if "No files found" in msg or "IO Error" in msg:
            pass 
        else:
            logger.info("[duckdb] view %s not created: %s", name, msg)
        
        # Robust fallback: includes common columns to prevent downstream CTE/join failures
        cols = [
            "1 AS dummy",
            "CAST(NULL AS BIGINT) AS product_id",
            "CAST(NULL AS DATE) AS date",
            "CAST(NULL AS DATE) AS effective_date",
            "CAST(NULL AS BOOLEAN) AS is_active",
            "CAST(0 AS DOUBLE) AS cost_unit_tax_in",
            "CAST(0 AS DOUBLE) AS revenue_tax_in",
            "CAST(0 AS DOUBLE) AS revenue",
            "CAST(0 AS DOUBLE) AS quantity",
            "CAST(NULL AS BIGINT) AS source_tax_id",
            "CAST(NULL AS VARCHAR) AS cost_source",
            "CAST(3 AS INTEGER) AS priority",
            "CAST(0 AS DOUBLE) AS cogs_tax_in",
            "CAST(0 AS DOUBLE) AS gross_profit",
            "CAST(0 AS BIGINT) AS transactions",
            "CAST(0 AS BIGINT) AS lines",
            "CAST(0 AS DOUBLE) AS items_sold",
            "CAST(0 AS DOUBLE) AS pos_revenue",
            "CAST(0 AS BIGINT) AS pos_transactions",
            "CAST(0 AS DOUBLE) AS so_revenue",
            "CAST(0 AS BIGINT) AS so_transactions",
            "CAST(0 AS DOUBLE) AS total_revenue",
            "CAST(0 AS BIGINT) AS total_transactions",
            "CAST(NULL AS TIMESTAMP) AS movement_date",
            "CAST(NULL AS DATE) AS snapshot_date",
            "CAST(NULL AS VARCHAR) AS order_ref",
            "CAST(NULL AS VARCHAR) AS move_name",
            "CAST(0 AS BIGINT) AS order_id",
            "CAST(0 AS BIGINT) AS move_id",
            "CAST(0 AS BIGINT) AS line_id",
            "CAST(0 AS BIGINT) AS move_line_id",
            "CAST(0 AS BIGINT) AS vendor_id",
            "CAST(0 AS BIGINT) AS vendor_commercial_partner_id",
            "CAST(NULL AS VARCHAR) AS vendor_commercial_partner_name",
            "CAST(0 AS BIGINT) AS purchase_order_id",
            "CAST(0 AS DOUBLE) AS actual_price",
            "CAST(0 AS DOUBLE) AS price_unit",
            "CAST(0 AS DOUBLE) AS price_subtotal",
            "CAST(0 AS DOUBLE) AS product_qty",
            "CAST(0 AS DOUBLE) AS qty_received",
            "CAST(0 AS BIGINT) AS vendor_company_id",
            "CAST(NULL AS VARCHAR) AS vendor_company_name",
            "CAST(0 AS BIGINT) AS po_count",
            "CAST(0 AS BIGINT) AS po_line_count",
            "CAST(0 AS DOUBLE) AS total_po_value",
            "CAST(0 AS DOUBLE) AS total_ordered_qty",
            "CAST(0 AS DOUBLE) AS total_received_qty",
            "CAST(0 AS BIGINT) AS bill_count",
            "CAST(0 AS DOUBLE) AS total_bill_value",
            "CAST(0 AS DOUBLE) AS lead_time_days_sum",
            "CAST(0 AS BIGINT) AS lead_time_po_count",
            "CAST(0 AS BIGINT) AS location_id",
            "CAST(0 AS BIGINT) AS location_src_id",
            "CAST(0 AS BIGINT) AS location_dest_id",
            "CAST(0 AS DOUBLE) AS qty_moved",
            "CAST(0 AS DOUBLE) AS on_hand_qty",
        ]
        conn.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT {', '.join(cols)} WHERE FALSE")



def _empty_view(conn, name, schema):
    """Create an empty view with an explicit schema list of (name, type)."""
    cols = ", ".join([f"CAST(NULL AS {typ}) AS {col}" for col, typ in schema])
    conn.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT {cols} WHERE FALSE")


def _raw_parquet_view(conn, raw_name, parquet_subdir):
    path = _gp(parquet_subdir) + "/**/*.parquet"
    conn.execute(
        "CREATE OR REPLACE VIEW " + raw_name +
        " AS SELECT * FROM read_parquet('" + path + "', union_by_name=True, hive_partitioning=1, filename=true)"
    )
    return {row[0] for row in conn.execute(f"DESCRIBE {raw_name}").fetchall()}


def _col(cols, name, expr_if_present, expr_if_missing):
    return expr_if_present if name in cols else expr_if_missing


def _create_fact_purchases_view(conn):
    schema = [
        ('date', 'TIMESTAMP'), ('move_id', 'BIGINT'), ('move_name', 'VARCHAR'),
        ('vendor_id', 'BIGINT'), ('vendor_name', 'VARCHAR'),
        ('vendor_commercial_partner_id', 'BIGINT'), ('vendor_commercial_partner_name', 'VARCHAR'),
        ('purchase_order_id', 'BIGINT'), ('purchase_order_name', 'VARCHAR'),
        ('move_line_id', 'BIGINT'), ('product_id', 'BIGINT'), ('price_unit', 'DOUBLE'),
        ('actual_price', 'DOUBLE'), ('quantity', 'DOUBLE'), ('tax_id', 'BIGINT'),
        ('tax_name', 'VARCHAR'), ('tax_ids_json', 'VARCHAR'), ('is_free_item', 'BOOLEAN'),
    ]
    try:
        raw = '__fact_purchases_raw'
        cols = _raw_parquet_view(conn, raw, 'fact_purchases')
        vendor_comm_id = _col(
            cols, 'vendor_commercial_partner_id',
            "COALESCE(TRY_CAST(vendor_commercial_partner_id AS BIGINT), TRY_CAST(vendor_id AS BIGINT), 0)",
            "COALESCE(TRY_CAST(vendor_id AS BIGINT), 0)",
        )
        vendor_comm_name = _col(
            cols, 'vendor_commercial_partner_name',
            "COALESCE(vendor_commercial_partner_name, vendor_name, '')",
            "COALESCE(vendor_name, '')",
        )
        conn.execute(f"""
            CREATE OR REPLACE VIEW fact_purchases AS
            SELECT
                TRY_CAST(date AS TIMESTAMP) AS date,
                COALESCE(TRY_CAST(move_id AS BIGINT), 0) AS move_id,
                COALESCE(move_name, '') AS move_name,
                COALESCE(TRY_CAST(vendor_id AS BIGINT), 0) AS vendor_id,
                COALESCE(vendor_name, '') AS vendor_name,
                {vendor_comm_id} AS vendor_commercial_partner_id,
                {vendor_comm_name} AS vendor_commercial_partner_name,
                TRY_CAST(purchase_order_id AS BIGINT) AS purchase_order_id,
                COALESCE(purchase_order_name, '') AS purchase_order_name,
                COALESCE(TRY_CAST(move_line_id AS BIGINT), 0) AS move_line_id,
                COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,
                COALESCE(TRY_CAST(price_unit AS DOUBLE), 0) AS price_unit,
                COALESCE(TRY_CAST(actual_price AS DOUBLE), 0) AS actual_price,
                COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,
                TRY_CAST(tax_id AS BIGINT) AS tax_id,
                COALESCE(tax_name, '') AS tax_name,
                COALESCE(tax_ids_json, '[]') AS tax_ids_json,
                COALESCE(TRY_CAST(is_free_item AS BOOLEAN), FALSE) AS is_free_item
            FROM {raw}
        """)
    except Exception as exc:
        msg = str(exc)
        if "No files found" not in msg and "IO Error" not in msg:
            logger.info("[duckdb] view fact_purchases not created: %s", msg)
        _empty_view(conn, 'fact_purchases', schema)


def _create_fact_purchase_orders_view(conn):
    schema = [
        ('date', 'DATE'), ('order_id', 'BIGINT'), ('order_ref', 'VARCHAR'),
        ('vendor_id', 'BIGINT'), ('vendor_commercial_partner_id', 'BIGINT'),
        ('vendor_commercial_partner_name', 'VARCHAR'), ('state', 'VARCHAR'), ('currency_id', 'BIGINT'),
    ]
    try:
        raw = '__fact_purchase_orders_raw'
        cols = _raw_parquet_view(conn, raw, 'fact_purchase_orders')
        vendor_comm_id = _col(
            cols, 'vendor_commercial_partner_id',
            "COALESCE(TRY_CAST(vendor_commercial_partner_id AS BIGINT), TRY_CAST(vendor_id AS BIGINT), 0)",
            "COALESCE(TRY_CAST(vendor_id AS BIGINT), 0)",
        )
        vendor_comm_name = _col(
            cols, 'vendor_commercial_partner_name',
            "COALESCE(vendor_commercial_partner_name, '')",
            "''",
        )
        conn.execute(f"""
            CREATE OR REPLACE VIEW fact_purchase_orders AS
            SELECT
                TRY_CAST(date AS DATE) AS date,
                COALESCE(TRY_CAST(order_id AS BIGINT), 0) AS order_id,
                COALESCE(order_ref, '') AS order_ref,
                COALESCE(TRY_CAST(vendor_id AS BIGINT), 0) AS vendor_id,
                {vendor_comm_id} AS vendor_commercial_partner_id,
                {vendor_comm_name} AS vendor_commercial_partner_name,
                COALESCE(state, '') AS state,
                COALESCE(TRY_CAST(currency_id AS BIGINT), 0) AS currency_id
            FROM {raw}
        """)
    except Exception as exc:
        msg = str(exc)
        if "No files found" not in msg and "IO Error" not in msg:
            logger.info("[duckdb] view fact_purchase_orders not created: %s", msg)
        _empty_view(conn, 'fact_purchase_orders', schema)

def _load_dimension_tables(conn):
    """Load small dimension parquet files into DuckDB tables for fast joins.

    Tables (not views) give DuckDB column statistics and avoid repeated
    filesystem scans on every query.
    """
    dp = DATA_LAKE_ROOT + '/star-schema/'

    # dim_products fallback schema must match all query references
    dim_products_schema = [
        ("product_id", "BIGINT"),
        ("product_name", "VARCHAR"),
        ("product_category", "VARCHAR"),
        ("product_parent_category", "VARCHAR"),
        ("product_brand", "VARCHAR"),
        ("product_barcode", "VARCHAR"),
        ("product_sku", "VARCHAR"),
        ("standard_price", "DOUBLE"),
    ]
    dim_products_path = dp + 'dim_products.parquet'
    if os.path.exists(dim_products_path):
        conn.execute(
            "CREATE TABLE dim_products AS SELECT * FROM read_parquet('"
            + dim_products_path + "', union_by_name=True)"
        )
    else:
        cols = ", ".join([f"CAST(NULL AS {t}) AS {n}" for n, t in dim_products_schema])
        conn.execute(f"CREATE TABLE dim_products AS SELECT {cols} WHERE FALSE")

    for name in ('dim_categories', 'dim_brands', 'dim_taxes'):
        path = dp + name + '.parquet'
        if os.path.exists(path):
            conn.execute(
                "CREATE TABLE " + name +
                " AS SELECT * FROM read_parquet('" + path + "', union_by_name=True)"
            )
        else:
            conn.execute("CREATE TABLE " + name + " AS SELECT 1 AS dummy WHERE FALSE")

    # dim_partners needs an explicit fallback/compat schema because vendor
    # analytics roll individual contacts up to their parent/commercial company.
    # Older dim_partners parquet files may not have these parent columns yet.
    dim_partners_schema = [
        ("partner_id", "BIGINT"),
        ("partner_name", "VARCHAR"),
        ("partner_ref", "VARCHAR"),
        ("partner_email", "VARCHAR"),
        ("partner_phone", "VARCHAR"),
        ("is_company", "BOOLEAN"),
        ("parent_partner_id", "BIGINT"),
        ("parent_partner_name", "VARCHAR"),
        ("commercial_partner_id", "BIGINT"),
        ("commercial_partner_name", "VARCHAR"),
    ]
    dim_partners_path = dp + 'dim_partners.parquet'
    if os.path.exists(dim_partners_path):
        conn.execute(
            "CREATE TABLE dim_partners AS SELECT * FROM read_parquet('"
            + dim_partners_path + "', union_by_name=True)"
        )
        existing_cols = {
            row[1] for row in conn.execute("PRAGMA table_info('dim_partners')").fetchall()
        }
        for col_name, col_type in dim_partners_schema:
            if col_name not in existing_cols:
                conn.execute(f"ALTER TABLE dim_partners ADD COLUMN {col_name} {col_type}")
    else:
        cols = ", ".join([f"CAST(NULL AS {t}) AS {n}" for n, t in dim_partners_schema])
        conn.execute(f"CREATE TABLE dim_partners AS SELECT {cols} WHERE FALSE")

    # dim_locations for stock quant filtering
    dim_locations_path = dp + 'dim_locations.parquet'
    if os.path.exists(dim_locations_path):
        conn.execute(
            "CREATE TABLE dim_locations AS SELECT * FROM read_parquet('"
            + dim_locations_path + "', union_by_name=True)"
        )
    else:
        conn.execute(
            "CREATE TABLE dim_locations AS SELECT "
            "CAST(NULL AS BIGINT) AS location_id, "
            "CAST(NULL AS VARCHAR) AS location_name, "
            "CAST(NULL AS VARCHAR) AS location_usage, "
            "CAST(NULL AS BOOLEAN) AS scrap_location "
            "WHERE FALSE"
        )


def _create_views(conn):
    """Create all DuckDB views over Parquet files on a fresh connection."""
    t0 = time.time()
    _load_dimension_tables(conn)

    # --- Fact views ---
    _try_create_view(conn, "fact_sales",
        "SELECT"
        " TRY_CAST(date AS DATE) AS date,"
        " COALESCE(TRY_CAST(order_id AS BIGINT), 0) AS order_id,"
        " COALESCE(order_ref, '') AS order_ref,"
        " COALESCE(TRY_CAST(pos_config_id AS BIGINT), 0) AS pos_config_id,"
        " COALESCE(TRY_CAST(cashier_id AS BIGINT), 0) AS cashier_id,"
        " COALESCE(TRY_CAST(customer_id AS BIGINT), 0) AS customer_id,"
        " COALESCE(payment_method_ids, '') AS payment_method_ids,"
        " COALESCE(TRY_CAST(line_id AS BIGINT), 0) AS line_id,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(discount_amount AS DOUBLE), 0) AS discount_amount,"
        " COALESCE(TRY_CAST(revenue AS DOUBLE), 0) AS revenue"
        " FROM read_parquet('" + _gp('fact_sales') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "fact_invoice_sales",
        "SELECT"
        " TRY_CAST(date AS TIMESTAMP) AS date,"
        " COALESCE(TRY_CAST(move_id AS BIGINT), 0) AS move_id,"
        " COALESCE(move_name, '') AS move_name,"
        " COALESCE(TRY_CAST(customer_id AS BIGINT), 0) AS customer_id,"
        " COALESCE(customer_name, '') AS customer_name,"
        " COALESCE(TRY_CAST(move_line_id AS BIGINT), 0) AS move_line_id,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(price_unit AS DOUBLE), 0) AS price_unit,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(tax_id AS BIGINT), 0) AS tax_id,"
        " COALESCE(tax_ids_json, '[]') AS tax_ids_json,"
        " FALSE AS is_free_item"
        " FROM read_parquet('" + _gp('fact_invoice_sales') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _create_fact_purchases_view(conn)

    _try_create_view(conn, "fact_inventory_moves",
        "SELECT"
        " TRY_CAST(date AS TIMESTAMP) AS movement_date,"
        " COALESCE(TRY_CAST(move_id AS BIGINT), 0) AS move_id,"
        " TRY_CAST(move_line_id AS BIGINT) AS move_line_id,"
        " TRY_CAST(product_id AS BIGINT) AS product_id,"
        " COALESCE(product_name, '') AS product_name,"
        " COALESCE(product_brand, '') AS product_brand,"
        " TRY_CAST(location_src_id AS BIGINT) AS location_src_id,"
        " COALESCE(location_src_name, '') AS location_src_name,"
        " TRY_CAST(location_dest_id AS BIGINT) AS location_dest_id,"
        " COALESCE(location_dest_name, '') AS location_dest_name,"
        " COALESCE(TRY_CAST(qty_moved AS DOUBLE), 0) AS qty_moved,"
        " TRY_CAST(uom_id AS BIGINT) AS uom_id,"
        " COALESCE(uom_name, '') AS uom_name,"
        " COALESCE(uom_category, '') AS uom_category,"
        " COALESCE(movement_type, '') AS movement_type,"
        " COALESCE(TRY_CAST(inventory_adjustment_flag AS BOOLEAN), FALSE) AS inventory_adjustment_flag,"
        " TRY_CAST(manufacturing_order_id AS BIGINT) AS manufacturing_order_id,"
        " TRY_CAST(picking_id AS BIGINT) AS picking_id,"
        " COALESCE(picking_type_code, '') AS picking_type_code,"
        " COALESCE(reference, '') AS reference,"
        " COALESCE(origin_reference, '') AS origin_reference,"
        " TRY_CAST(source_partner_id AS BIGINT) AS source_partner_id,"
        " COALESCE(source_partner_name, '') AS source_partner_name,"
        " TRY_CAST(destination_partner_id AS BIGINT) AS destination_partner_id,"
        " COALESCE(destination_partner_name, '') AS destination_partner_name,"
        " TRY_CAST(created_by_user AS BIGINT) AS created_by_user,"
        " TRY_CAST(create_date AS TIMESTAMP) AS create_date"
        " FROM read_parquet('" + _gp('fact_inventory_moves') + "/**/*.parquet',"
        " union_by_name=True, filename=true)")

    _try_create_view(conn, "fact_stock_on_hand_snapshot",
        "SELECT"
        " TRY_CAST(snapshot_date AS DATE) AS snapshot_date,"
        " COALESCE(TRY_CAST(quant_id AS BIGINT), 0) AS quant_id,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " TRY_CAST(location_id AS BIGINT) AS location_id,"
        " TRY_CAST(lot_id AS BIGINT) AS lot_id,"
        " TRY_CAST(owner_id AS BIGINT) AS owner_id,"
        " TRY_CAST(company_id AS BIGINT) AS company_id,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(reserved_quantity AS DOUBLE), 0) AS reserved_quantity"
        " FROM read_parquet('" + _gp('fact_stock_on_hand_snapshot') + "/**/*.parquet',"
        " union_by_name=True, filename=true)")

    # --- Cost / profit views ---
    _try_create_view(conn, "fact_product_cost_events",
        "SELECT"
        " TRY_CAST(date AS DATE) AS date,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(cost_unit_tax_in AS DOUBLE), 0) AS cost_unit_tax_in,"
        " COALESCE(TRY_CAST(source_move_id AS BIGINT), 0) AS source_move_id,"
        " COALESCE(TRY_CAST(source_tax_id AS BIGINT), 0) AS source_tax_id"
        " FROM read_parquet('" + _gp('fact_product_cost_events') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "fact_product_cost_latest_daily",
        "SELECT"
        " TRY_CAST(date AS DATE) AS date,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(cost_unit_tax_in AS DOUBLE), 0) AS cost_unit_tax_in,"
        " COALESCE(TRY_CAST(source_move_id AS BIGINT), 0) AS source_move_id,"
        " COALESCE(TRY_CAST(source_tax_id AS BIGINT), 0) AS source_tax_id"
        " FROM read_parquet('" + _gp('fact_product_cost_latest_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "fact_product_beginning_costs",
        "SELECT"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(cost_unit_tax_in AS DOUBLE), 0) AS cost_unit_tax_in,"
        " COALESCE(TRY_CAST(source_tax_id AS BIGINT), 0) AS source_tax_id,"
        " COALESCE(TRY_CAST(effective_date AS DATE), DATE '2025-02-10') AS effective_date,"
        " COALESCE(TRY_CAST(is_active AS BOOLEAN), TRUE) AS is_active,"
        " COALESCE(notes, '') AS notes"
        " FROM read_parquet('" + _gp('fact_product_beginning_costs') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)"
        " WHERE COALESCE(TRY_CAST(is_active AS BOOLEAN), TRUE) = TRUE")

    _try_create_view(conn, "fact_product_legacy_costs",
        "SELECT"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(cost_unit_tax_in AS DOUBLE), 0) AS cost_unit_tax_in,"
        " COALESCE(TRY_CAST(source_tax_id AS BIGINT), 0) AS source_tax_id,"
        " COALESCE(TRY_CAST(effective_date AS DATE), DATE '2025-02-10') AS effective_date,"
        " COALESCE(TRY_CAST(cost_source AS VARCHAR), 'unknown') AS cost_source,"
        " COALESCE(TRY_CAST(priority AS INTEGER), 3) AS priority,"
        " COALESCE(TRY_CAST(is_active AS BOOLEAN), TRUE) AS is_active,"
        " COALESCE(TRY_CAST(created_at AS TIMESTAMP), TIMESTAMP '2025-02-10 00:00:00') AS created_at,"
        " COALESCE(notes, '') AS notes"
        " FROM read_parquet('" + _gp('fact_product_legacy_costs') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)"
        " WHERE COALESCE(TRY_CAST(is_active AS BOOLEAN), TRUE) = TRUE")

    _try_create_view(conn, "fact_product_costs_unified",
        "WITH latest_costs AS ("
        " SELECT product_id, cost_unit_tax_in, source_tax_id,"
        " 'latest_purchase' AS cost_source, 1 AS priority, date AS effective_date"
        " FROM read_parquet('" + _gp('fact_product_cost_latest_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)"
        " WHERE cost_unit_tax_in > 0"
        "),"
        " standard_costs AS ("
        " SELECT p.product_id, COALESCE(TRY_CAST(p.standard_price AS DOUBLE), 0) AS cost_unit_tax_in,"
        " 0 AS source_tax_id, 'standard_price' AS cost_source, 2 AS priority,"
        " DATE '2025-02-10' AS effective_date"
        " FROM dim_products p"
        " WHERE COALESCE(TRY_CAST(p.standard_price AS DOUBLE), 0) > 0"
        "   AND NOT EXISTS (SELECT 1 FROM latest_costs lc WHERE lc.product_id = p.product_id AND lc.product_id IS NOT NULL)"
        "),"
        " legacy_costs AS ("
        " SELECT product_id, cost_unit_tax_in, source_tax_id, cost_source, priority, effective_date"
        " FROM fact_product_legacy_costs"
        " WHERE is_active = TRUE AND cost_unit_tax_in > 0"
        "),"
        " all_costs AS (SELECT * FROM latest_costs UNION ALL SELECT * FROM standard_costs UNION ALL SELECT * FROM legacy_costs),"
        " ranked_costs AS ("
        " SELECT product_id, cost_unit_tax_in, source_tax_id, cost_source, effective_date,"
        " ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY priority ASC, effective_date DESC) AS rn"
        " FROM all_costs"
        ")"
        " SELECT product_id, cost_unit_tax_in, source_tax_id, cost_source, effective_date"
        " FROM ranked_costs WHERE rn = 1")

    _try_create_view(conn, "fact_sales_lines_profit",
        "SELECT"
        " TRY_CAST(date AS DATE) AS date,"
        " COALESCE(TRY_CAST(txn_id AS BIGINT), 0) AS txn_id,"
        " COALESCE(TRY_CAST(line_id AS BIGINT), 0) AS line_id,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(revenue_tax_in AS DOUBLE), 0) AS revenue_tax_in,"
        " COALESCE(TRY_CAST(cost_unit_tax_in AS DOUBLE), 0) AS cost_unit_tax_in,"
        " COALESCE(TRY_CAST(cogs_tax_in AS DOUBLE), 0) AS cogs_tax_in,"
        " COALESCE(TRY_CAST(gross_profit AS DOUBLE), 0) AS gross_profit,"
        " COALESCE(TRY_CAST(source_cost_move_id AS BIGINT), 0) AS source_cost_move_id,"
        " COALESCE(TRY_CAST(source_cost_tax_id AS BIGINT), 0) AS source_cost_tax_id"
        " FROM read_parquet('" + _gp('fact_sales_lines_profit') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    # --- Aggregate views (fast path) ---
    _try_create_view(conn, "agg_profit_daily",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(revenue_tax_in AS DOUBLE), 0) AS revenue_tax_in,"
        " COALESCE(TRY_CAST(cogs_tax_in AS DOUBLE), 0) AS cogs_tax_in,"
        " COALESCE(TRY_CAST(gross_profit AS DOUBLE), 0) AS gross_profit,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(transactions AS BIGINT), 0) AS transactions,"
        " COALESCE(TRY_CAST(lines AS BIGINT), 0) AS lines"
        " FROM read_parquet('" + _gp('agg_profit_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_profit_daily_by_product",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(revenue_tax_in AS DOUBLE), 0) AS revenue_tax_in,"
        " COALESCE(TRY_CAST(cogs_tax_in AS DOUBLE), 0) AS cogs_tax_in,"
        " COALESCE(TRY_CAST(gross_profit AS DOUBLE), 0) AS gross_profit,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(lines AS BIGINT), 0) AS lines"
        " FROM read_parquet('" + _gp('agg_profit_daily_by_product') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_sales_daily",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(revenue AS DOUBLE), 0) AS revenue,"
        " COALESCE(TRY_CAST(transactions AS BIGINT), 0) AS transactions,"
        " COALESCE(TRY_CAST(items_sold AS DOUBLE), 0) AS items_sold,"
        " COALESCE(TRY_CAST(lines AS BIGINT), 0) AS lines"
        " FROM read_parquet('" + _gp('agg_sales_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_sales_daily_by_product",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(revenue AS DOUBLE), 0) AS revenue,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(lines AS BIGINT), 0) AS lines"
        " FROM read_parquet('" + _gp('agg_sales_daily_by_product') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_sales_daily_by_principal",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(principal, 'Unknown') AS principal,"
        " COALESCE(TRY_CAST(revenue AS DOUBLE), 0) AS revenue,"
        " COALESCE(TRY_CAST(quantity AS DOUBLE), 0) AS quantity,"
        " COALESCE(TRY_CAST(lines AS BIGINT), 0) AS lines"
        " FROM read_parquet('" + _gp('agg_sales_daily_by_principal') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    # --- Executive revenue fact tables ---
    _try_create_view(conn, "fact_pos_orders",
        "SELECT"
        " TRY_CAST(date AS DATE) AS date,"
        " COALESCE(TRY_CAST(order_id AS BIGINT), 0) AS order_id,"
        " COALESCE(order_ref, '') AS order_ref,"
        " COALESCE(TRY_CAST(pos_config_id AS BIGINT), 0) AS pos_config_id,"
        " COALESCE(TRY_CAST(cashier_id AS BIGINT), 0) AS cashier_id,"
        " COALESCE(TRY_CAST(customer_id AS BIGINT), 0) AS customer_id,"
        " COALESCE(TRY_CAST(amount_total AS DOUBLE), 0) AS amount_total,"
        " COALESCE(TRY_CAST(amount_paid AS DOUBLE), 0) AS amount_paid,"
        " COALESCE(TRY_CAST(amount_tax AS DOUBLE), 0) AS amount_tax,"
        " COALESCE(TRY_CAST(amount_return AS DOUBLE), 0) AS amount_return,"
        " COALESCE(state, '') AS state,"
        " COALESCE(payment_method_ids, '[]') AS payment_method_ids"
        " FROM read_parquet('" + _gp('fact_pos_orders') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "fact_sale_orders",
        "SELECT"
        " TRY_CAST(date AS DATE) AS date,"
        " COALESCE(TRY_CAST(order_id AS BIGINT), 0) AS order_id,"
        " COALESCE(order_ref, '') AS order_ref,"
        " COALESCE(TRY_CAST(partner_id AS BIGINT), 0) AS partner_id,"
        " COALESCE(TRY_CAST(amount_total AS DOUBLE), 0) AS amount_total,"
        " COALESCE(TRY_CAST(amount_untaxed AS DOUBLE), 0) AS amount_untaxed,"
        " COALESCE(TRY_CAST(amount_tax AS DOUBLE), 0) AS amount_tax,"
        " COALESCE(state, '') AS state"
        " FROM read_parquet('" + _gp('fact_sale_orders') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _create_fact_purchase_orders_view(conn)

    _try_create_view(conn, "fact_purchase_order_lines",
        "SELECT"
        " COALESCE(TRY_CAST(line_id AS BIGINT), 0) AS line_id,"
        " COALESCE(TRY_CAST(order_id AS BIGINT), 0) AS order_id,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(product_qty AS DOUBLE), 0) AS product_qty,"
        " COALESCE(TRY_CAST(qty_received AS DOUBLE), 0) AS qty_received,"
        " COALESCE(TRY_CAST(price_unit AS DOUBLE), 0) AS price_unit,"
        " COALESCE(TRY_CAST(price_subtotal AS DOUBLE), 0) AS price_subtotal,"
        " COALESCE(date_planned, '') AS date_planned"
        " FROM read_parquet('" + _gp('fact_purchase_order_lines') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_vendor_company_daily",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(vendor_company_id AS BIGINT), 0) AS vendor_company_id,"
        " COALESCE(vendor_company_name, '') AS vendor_company_name,"
        " COALESCE(TRY_CAST(po_count AS BIGINT), 0) AS po_count,"
        " COALESCE(TRY_CAST(po_line_count AS BIGINT), 0) AS po_line_count,"
        " COALESCE(TRY_CAST(total_po_value AS DOUBLE), 0) AS total_po_value,"
        " COALESCE(TRY_CAST(total_ordered_qty AS DOUBLE), 0) AS total_ordered_qty,"
        " COALESCE(TRY_CAST(total_received_qty AS DOUBLE), 0) AS total_received_qty,"
        " COALESCE(TRY_CAST(bill_count AS BIGINT), 0) AS bill_count,"
        " COALESCE(TRY_CAST(total_bill_value AS DOUBLE), 0) AS total_bill_value,"
        " COALESCE(TRY_CAST(lead_time_days_sum AS DOUBLE), 0) AS lead_time_days_sum,"
        " COALESCE(TRY_CAST(lead_time_po_count AS BIGINT), 0) AS lead_time_po_count"
        " FROM read_parquet('" + _gp('agg_vendor_company_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_executive_revenue_daily",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(pos_revenue AS DOUBLE), 0) AS pos_revenue,"
        " COALESCE(TRY_CAST(pos_transactions AS BIGINT), 0) AS pos_transactions,"
        " COALESCE(TRY_CAST(so_revenue AS DOUBLE), 0) AS so_revenue,"
        " COALESCE(TRY_CAST(so_transactions AS BIGINT), 0) AS so_transactions,"
        " COALESCE(TRY_CAST(total_revenue AS DOUBLE), 0) AS total_revenue,"
        " COALESCE(TRY_CAST(total_transactions AS BIGINT), 0) AS total_transactions"
        " FROM read_parquet('" + _gp('agg_executive_revenue_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_inventory_snapshot_daily",
        "SELECT"
        " COALESCE(TRY_CAST(snapshot_date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS snapshot_date,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(on_hand_qty AS DOUBLE), 0) AS on_hand_qty,"
        " COALESCE(TRY_CAST(qty_in_cumulative AS DOUBLE), 0) AS qty_in_cumulative,"
        " COALESCE(TRY_CAST(qty_out_cumulative AS DOUBLE), 0) AS qty_out_cumulative,"
        " COALESCE(TRY_CAST(qty_net_cumulative AS DOUBLE), 0) AS qty_net_cumulative"
        " FROM read_parquet('" + _gp('agg_inventory_snapshot_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    _try_create_view(conn, "agg_inventory_daily",
        "SELECT"
        " COALESCE(TRY_CAST(date AS DATE),"
        " MAKE_DATE(TRY_CAST(year AS INTEGER), TRY_CAST(month AS INTEGER), TRY_CAST(day AS INTEGER))) AS date,"
        " COALESCE(TRY_CAST(product_id AS BIGINT), 0) AS product_id,"
        " COALESCE(TRY_CAST(qty_in AS DOUBLE), 0) AS qty_in,"
        " COALESCE(TRY_CAST(qty_out AS DOUBLE), 0) AS qty_out,"
        " COALESCE(TRY_CAST(qty_net AS DOUBLE), 0) AS qty_net,"
        " COALESCE(TRY_CAST(move_lines AS BIGINT), 0) AS move_lines"
        " FROM read_parquet('" + _gp('agg_inventory_daily') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)")

    # --- Combined sales view (POS + invoice, excluding cancelled) ---
    # IMPORTANT: use TRY_CAST(date AS TIMESTAMP) to preserve hour/minute/second
    # for hourly queries. Hive-partition columns (year/month/day) alone lose time.
    _try_create_view(conn, "fact_sales_all",
        "SELECT"
        " COALESCE(TRY_CAST(date AS TIMESTAMP), MAKE_DATE(year, CAST(month AS INTEGER), CAST(day AS INTEGER))::TIMESTAMP) AS date,"
        " order_id AS txn_id, line_id AS line_id, product_id,"
        " revenue, quantity, year, month, day, order_ref"
        " FROM read_parquet('" + _gp('fact_sales') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)"
        " WHERE COALESCE(order_ref, '') != '/' OR order_ref IS NULL"
        " UNION ALL"
        " SELECT"
        " COALESCE(TRY_CAST(date AS TIMESTAMP), MAKE_DATE(year, CAST(month AS INTEGER), CAST(day AS INTEGER))::TIMESTAMP) AS date,"
        " move_id AS txn_id, move_line_id AS line_id, product_id,"
        " price_unit * quantity AS revenue, quantity, year, month, day, move_name AS order_ref"
        " FROM read_parquet('" + _gp('fact_invoice_sales') + "/**/*.parquet',"
        " union_by_name=True, hive_partitioning=1, filename=true)"
        " WHERE COALESCE(move_name, '') != '/' OR move_name IS NULL")

    logger.info("[duckdb] all views created in %.3fs", time.time() - t0)


# ---------------------------------------------------------------------------
# Query Functions (Dashboard-facing API)
# ---------------------------------------------------------------------------

def query_sales_by_principal(start_date, end_date, limit=20):
    with _query_conn() as conn:
        q = ("SELECT principal, SUM(revenue) AS revenue"
             " FROM agg_sales_daily_by_principal"
             " WHERE date >= ? AND date < ? + INTERVAL 1 DAY"
             " GROUP BY principal ORDER BY revenue DESC LIMIT ?")
        t0 = time.time()
        try:
            result = conn.execute(q, [start_date, end_date, int(limit)]).fetchdf()
            logger.info("[TIMING] query_sales_by_principal: %.3fs", time.time() - t0)
            return result
        except Exception as exc:
            logger.error("query_sales_by_principal failed: %s", exc)
            return pd.DataFrame(columns=["principal", "revenue"])


def query_sales_trends(start_date, end_date, period='daily'):
    with _query_conn() as conn:
        trunc_map = {'daily': 'day', 'weekly': 'week', 'monthly': 'month'}
        if period not in trunc_map:
            raise ValueError("Period must be 'daily', 'weekly', or 'monthly'")
        te = trunc_map[period]

        q = ("WITH date_series AS ("
             " SELECT date_trunc('" + te + "', date) AS period_start,"
             " date_trunc('" + te + "', date) + INTERVAL '1 " + te + "' AS period_end"
             " FROM generate_series("
             " date_trunc('" + te + "', ?::DATE)::TIMESTAMP,"
             " date_trunc('" + te + "', ?::DATE)::TIMESTAMP,"
             " INTERVAL '1 " + te + "'"
             " ) AS t(date)"
             ")"
             " SELECT ds.period_start AS date,"
             " COALESCE(SUM(a.revenue), 0) AS revenue,"
             " COALESCE(SUM(a.transactions), 0) AS transactions,"
             " COALESCE(SUM(a.items_sold), 0) AS items_sold,"
             " CASE WHEN SUM(a.transactions) > 0 THEN SUM(a.revenue)/SUM(a.transactions) ELSE 0 END"
             " AS avg_transaction_value"
             " FROM date_series ds"
             " LEFT JOIN agg_sales_daily a ON a.date >= ds.period_start AND a.date < ds.period_end"
             " GROUP BY ds.period_start ORDER BY ds.period_start")

        t0 = time.time()
        result = conn.execute(q, [start_date, end_date]).fetchdf()
        logger.info("[TIMING] query_sales_trends: %.3fs", time.time() - t0)
        return result


def query_hourly_sales_pattern(target_date):
    with _query_conn() as conn:
        q = ("WITH hours AS (SELECT UNNEST(RANGE(7, 24)) AS hour),"
             " sales AS ("
             " SELECT EXTRACT(HOUR FROM date)::INT AS hour,"
             " SUM(revenue) AS revenue,"
             " COALESCE(NULLIF(COUNT(DISTINCT txn_id), 0), COUNT(*)) AS transactions"
             " FROM fact_sales_all"
             " WHERE date >= ? AND date < ? + INTERVAL 1 DAY"
             " AND EXTRACT(HOUR FROM date) BETWEEN 7 AND 23"
             " GROUP BY 1"
             " )"
             " SELECT h.hour, COALESCE(s.revenue, 0) AS revenue, COALESCE(s.transactions, 0) AS transactions"
             " FROM hours h LEFT JOIN sales s ON h.hour = s.hour"
             " ORDER BY h.hour")
        t0 = time.time()
        result = conn.execute(q, [target_date, target_date]).fetchdf()
        logger.info("[TIMING] query_hourly_sales_pattern: %.3fs", time.time() - t0)
        return result


def query_top_products(start_date, end_date, limit=20):
    with _query_conn() as conn:
        q = ("WITH product_agg AS ("
             " SELECT product_id, SUM(quantity) AS quantity_sold, SUM(revenue) AS total_unit_price"
             " FROM agg_sales_daily_by_product"
             " WHERE date >= ? AND date < ? + INTERVAL 1 DAY"
             " GROUP BY product_id ORDER BY total_unit_price DESC LIMIT ?"
             ")"
             " SELECT"
             " COALESCE(p.product_name, 'Product ' || s.product_id::VARCHAR) AS product_name,"
             " COALESCE(p.product_category, 'Unknown Category') AS category,"
             " s.quantity_sold, s.total_unit_price"
             " FROM product_agg s LEFT JOIN dim_products p ON s.product_id = p.product_id"
             " ORDER BY s.total_unit_price DESC")
        t0 = time.time()
        result = conn.execute(q, [start_date, end_date, limit]).fetchdf()
        logger.info("[TIMING] query_top_products: %.3fs", time.time() - t0)
        return result


def query_revenue_comparison(start_date, end_date):
    with _query_conn() as conn:
        period_days = (end_date - start_date).days + 1
        prev_start = start_date - timedelta(days=period_days)
        prev_end = start_date - timedelta(days=1)

        q = ("SELECT"
             " SUM(revenue) FILTER (WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY) AS curr_rev,"
             " SUM(transactions) FILTER (WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY) AS curr_txn,"
             " SUM(items_sold) FILTER (WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY) AS curr_items,"
             " SUM(revenue) FILTER (WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY) AS prev_rev,"
             " SUM(transactions) FILTER (WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY) AS prev_txn,"
             " SUM(items_sold) FILTER (WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY) AS prev_items"
             " FROM agg_sales_daily"
             " WHERE date >= ?::DATE AND date < ?::DATE + INTERVAL 1 DAY")

        params = [
            start_date, end_date, start_date, end_date, start_date, end_date,
            prev_start, prev_end, prev_start, prev_end, prev_start, prev_end,
            prev_start, end_date
        ]
        t0 = time.time()
        row = conn.execute(q, params).fetchone()
        logger.info("[TIMING] query_revenue_comparison: %.3fs", time.time() - t0)
        cur_rev, cur_txn, cur_items, prev_rev, prev_txn, prev_items = [v or 0 for v in row]
        cur_atv = cur_rev / cur_txn if cur_txn else 0
        prev_atv = prev_rev / prev_txn if prev_txn else 0

        def _d(c, p):
            delta = c - p
            pct = (delta / p * 100) if p else 0
            return delta, pct

        dr, drp = _d(cur_rev, prev_rev)
        dt, dtp = _d(cur_txn, prev_txn)
        di, dip = _d(cur_items, prev_items)
        da, dap = _d(cur_atv, prev_atv)

        return {
            'current': {'revenue': cur_rev, 'transactions': cur_txn,
                        'items_sold': cur_items, 'avg_transaction_value': cur_atv},
            'previous': {'revenue': prev_rev, 'transactions': prev_txn,
                         'items_sold': prev_items, 'avg_transaction_value': prev_atv},
            'deltas': {
                'revenue': dr,
                'revenue_pct': drp,
                'transactions': dt,
                'transactions_pct': dtp,
                'items_sold': di,
                'items_sold_pct': dip,
                'avg_transaction_value': da,
                'avg_transaction_value_pct': dap,
            },
        }


def query_hourly_sales_heatmap(start_date, end_date):
    with _query_conn() as conn:
        q = ("SELECT date_trunc('day', date)::DATE AS date, EXTRACT(HOUR FROM date)::INT AS hour,"
             " SUM(revenue) AS revenue"
             " FROM fact_sales_all"
             " WHERE date >= ? AND date < ? + INTERVAL 1 DAY"
             " AND EXTRACT(HOUR FROM date) BETWEEN 7 AND 23"
             " GROUP BY 1, 2 ORDER BY 1, 2")
        t0 = time.time()
        result = conn.execute(q, [start_date, end_date]).fetchdf()
        logger.info("[TIMING] query_hourly_sales_heatmap: %.3fs", time.time() - t0)
        return result


def query_overview_summary(start_date, end_date):
    with _query_conn() as conn:
        q = ("WITH base AS ("
             " SELECT a.product_id, a.revenue, a.quantity,"
             " COALESCE(p.product_parent_category, 'Unknown') AS parent_cat,"
             " COALESCE(p.product_category, 'Unknown') AS cat,"
             " COALESCE(p.product_brand, 'Unknown') AS brand"
             " FROM agg_sales_daily_by_product a"
             " LEFT JOIN dim_products p ON a.product_id = p.product_id"
             " WHERE a.date >= ? AND a.date < ? + INTERVAL 1 DAY"
             "),"
             " summary AS (SELECT SUM(revenue) AS rev, SUM(quantity) AS qty FROM base),"
             " by_cat AS (SELECT parent_cat, cat, SUM(revenue) AS rev FROM base GROUP BY 1, 2),"
             " by_brand AS (SELECT parent_cat, cat, brand, SUM(revenue) AS rev FROM base GROUP BY 1, 2, 3)"
             " SELECT 'summary' AS type, NULL AS c1, NULL AS c2, NULL AS c3, rev, qty FROM summary"
             " UNION ALL SELECT 'cat', parent_cat, cat, NULL, rev, NULL FROM by_cat"
             " UNION ALL SELECT 'brand', parent_cat, cat, brand, rev, NULL FROM by_brand")
        t0 = time.time()
        rows = conn.execute(q, [start_date, end_date]).fetchall()
        logger.info("[TIMING] query_overview_summary: %.3fs", time.time() - t0)

        cat_nested = {}
        brand_nested = {}
        total_rev = 0.0
        total_qty = 0.0
        for rtype, c1, c2, c3, rev, qty in rows:
            rev = float(rev or 0)
            if rtype == 'summary':
                total_rev, total_qty = rev, float(qty or 0)
            elif rtype == 'cat':
                cat_nested.setdefault(c1, {})[c2] = rev
            elif rtype == 'brand':
                brand_nested.setdefault(c1, {}).setdefault(c2, {})[c3] = rev

        return {
            'target_date_start': start_date, 'target_date_end': end_date,
            'today_amount': total_rev, 'today_qty': total_qty,
            'prev_amount': 0.0,
            'categories_nested': cat_nested, 'brands_nested': brand_nested,
        }


def query_profit_summary(start_date, end_date):
    with _query_conn() as conn:
        q = ("SELECT"
             " COALESCE(SUM(e.total_revenue), 0) AS revenue,"
             " COALESCE(SUM(p.cogs_tax_in), 0) AS cogs,"
             " COALESCE(SUM(e.total_revenue), 0) - COALESCE(SUM(p.cogs_tax_in), 0) AS gross_profit,"
             " COALESCE(SUM(p.quantity), 0) AS quantity,"
             " COALESCE(SUM(e.total_transactions), 0) AS transactions,"
             " COALESCE(SUM(p.lines), 0) AS lines,"
             " CASE WHEN SUM(e.total_transactions) > 0 THEN SUM(e.total_revenue)/SUM(e.total_transactions) ELSE 0 END"
             " AS avg_transaction_value,"
             " CASE WHEN SUM(e.total_revenue) > 0 THEN (SUM(e.total_revenue) - SUM(p.cogs_tax_in))/SUM(e.total_revenue)*100 ELSE 0 END"
             " AS gross_margin_pct"
             " FROM agg_executive_revenue_daily e"
             " LEFT JOIN agg_profit_daily p ON e.date = p.date"
             " WHERE e.date >= ? AND e.date < ? + INTERVAL 1 DAY")
        t0 = time.time()
        row = conn.execute(q, [start_date, end_date]).fetchone()
        logger.info("[TIMING] query_profit_summary: %.3fs", time.time() - t0)
        revenue, cogs, gross_profit, quantity, transactions, lines, atv, margin_pct = [v or 0 for v in row]
        return {
            'revenue': float(revenue), 'cogs': float(cogs),
            'gross_profit': float(gross_profit), 'quantity': float(quantity),
            'transactions': int(transactions), 'lines': int(lines),
            'avg_transaction_value': float(atv), 'gross_margin_pct': float(margin_pct),
        }


def query_profit_trends(start_date, end_date, period='daily'):
    with _query_conn() as conn:
        te = 'day' if period == 'daily' else 'week' if period == 'weekly' else 'month'
        q = ("WITH date_series AS ("
             " SELECT date_trunc('" + te + "', date)::DATE AS period_start,"
             " date_trunc('" + te + "', date) + INTERVAL '1 " + te + "' AS period_end"
             " FROM generate_series("
             " date_trunc('" + te + "', ?::DATE)::TIMESTAMP,"
             " date_trunc('" + te + "', ?::DATE)::TIMESTAMP,"
             " INTERVAL '1 " + te + "'"
             " ) AS t(date)"
             ")"
             " SELECT"
             " ds.period_start AS date,"
             " COALESCE(SUM(e.total_revenue), 0) AS revenue,"
             " COALESCE(SUM(p.cogs_tax_in), 0) AS cogs,"
             " COALESCE(SUM(e.total_revenue), 0) - COALESCE(SUM(p.cogs_tax_in), 0) AS gross_profit,"
             " COALESCE(SUM(p.quantity), 0) AS items_sold,"
             " COALESCE(SUM(e.total_transactions), 0) AS transactions,"
             " COALESCE(SUM(p.lines), 0) AS lines,"
             " CASE WHEN SUM(e.total_transactions) > 0 THEN SUM(e.total_revenue)/SUM(e.total_transactions) ELSE 0 END"
             " AS avg_transaction_value,"
             " CASE WHEN SUM(e.total_revenue) > 0 THEN (SUM(e.total_revenue) - SUM(p.cogs_tax_in))/SUM(e.total_revenue)*100 ELSE 0 END"
             " AS gross_margin_pct"
             " FROM date_series ds"
             " LEFT JOIN agg_executive_revenue_daily e"
             " ON e.date >= ds.period_start AND e.date < ds.period_end"
             " LEFT JOIN agg_profit_daily p"
             " ON p.date >= ds.period_start AND p.date < ds.period_end"
             " GROUP BY ds.period_start ORDER BY ds.period_start")
        t0 = time.time()
        result = conn.execute(q, [start_date, end_date]).fetchdf()
        logger.info("[TIMING] query_profit_trends: %.3fs", time.time() - t0)
        return result


def query_profit_by_product(start_date, end_date, limit=20):
    with _query_conn() as conn:
        q = ("WITH product_agg AS ("
             " SELECT product_id,"
             " SUM(revenue_tax_in) AS total_revenue, SUM(cogs_tax_in) AS total_cogs,"
             " SUM(gross_profit) AS total_profit, SUM(quantity) AS total_quantity,"
             " SUM(lines) AS total_lines"
             " FROM agg_profit_daily_by_product"
             " WHERE date >= ? AND date < ? + INTERVAL 1 DAY"
             " GROUP BY product_id ORDER BY total_profit DESC LIMIT ?"
             ")"
             " SELECT s.product_id,"
             " COALESCE(p.product_name, 'Product ' || s.product_id::VARCHAR) AS product_name,"
             " COALESCE(p.product_category, 'Unknown Category') AS category,"
             " s.total_revenue, s.total_cogs, s.total_profit,"
             " s.total_quantity, s.total_lines,"
             " CASE WHEN s.total_revenue > 0 THEN s.total_profit/s.total_revenue*100 ELSE 0 END"
             " AS profit_margin_pct"
             " FROM product_agg s LEFT JOIN dim_products p ON s.product_id = p.product_id"
             " ORDER BY s.total_profit DESC")
        t0 = time.time()
        result = conn.execute(q, [start_date, end_date, limit]).fetchdf()
        logger.info("[TIMING] query_profit_by_product: %.3fs", time.time() - t0)
        return result


def query_profit_drilldown(start_date, end_date, product_id=None):
    with _query_conn() as conn:
        if product_id:
            w = "WHERE date >= ? AND date < date(?, '+1 day') AND product_id = ?"
            params = [start_date, end_date, product_id]
        else:
            w = "WHERE date >= ? AND date < date(?, '+1 day')"
            params = [start_date, end_date]
        q = ("SELECT date, txn_id, line_id, product_id, quantity,"
             " revenue_tax_in, cost_unit_tax_in, cogs_tax_in, gross_profit,"
             " CASE WHEN revenue_tax_in > 0 THEN gross_profit*100.0/revenue_tax_in ELSE 0 END"
             " AS profit_margin_pct"
             " FROM fact_sales_lines_profit " + w +
             " ORDER BY date, gross_profit DESC")
        t0 = time.time()
        result = conn.execute(q, params).fetchdf()
        logger.info("[TIMING] query_profit_drilldown: %.3fs", time.time() - t0)
        return result


def query_profit_revenue_by_category(start_date, end_date):
    with _query_conn() as conn:
        q = ("WITH product_agg AS ("
             " SELECT a.product_id, SUM(a.revenue_tax_in) AS revenue_tax_in"
             " FROM agg_profit_daily_by_product a"
             " WHERE a.date >= ? AND a.date < ? + INTERVAL 1 DAY"
             " GROUP BY a.product_id"
             ")"
             " SELECT COALESCE(p.product_parent_category, 'Unknown') AS parent_cat,"
             " COALESCE(p.product_category, 'Unknown') AS cat,"
             " SUM(s.revenue_tax_in) AS revenue"
             " FROM product_agg s LEFT JOIN dim_products p ON s.product_id = p.product_id"
             " GROUP BY parent_cat, cat ORDER BY revenue DESC")
        t0 = time.time()
        rows = conn.execute(q, [start_date, end_date]).fetchall()
        logger.info("[TIMING] query_profit_revenue_by_category: %.3fs", time.time() - t0)
        result = {}
        for parent_cat, cat, revenue in rows:
            result.setdefault(str(parent_cat), {})[str(cat)] = float(revenue or 0)
        return result


def query_inventory_snapshot(snapshot_date):
    with _query_conn() as conn:
        path = DATA_LAKE_ROOT + '/star-schema/fact_stock_on_hand_snapshot/**/*.parquet'
        q = ("SELECT product_id, SUM(quantity) AS qty_on_hand"
             " FROM read_parquet('" + path + "', hive_partitioning=1)"
             " WHERE snapshot_date = ?"
             " GROUP BY product_id LIMIT 5000")
        t0 = time.time()
        df = conn.execute(q, [snapshot_date]).fetchdf()
        logger.info("[TIMING] query_inventory_snapshot: %.3fs", time.time() - t0)
        return df


def query_discount_impact(start_date, end_date, min_lines=5, limit=20):
    with _query_conn() as conn:
        q = ("""
        WITH product_lines AS (
            SELECT
                product_id,
                CASE WHEN discount_amount > 0 THEN 1 ELSE 0 END AS is_discounted,
                quantity,
                revenue,
                discount_amount
            FROM fact_sales
            WHERE date >= ? AND date < ? + INTERVAL 1 DAY
        ),
        product_stats AS (
            SELECT
                product_id,
                SUM(CASE WHEN is_discounted = 1 THEN quantity ELSE 0 END) AS qty_discounted,
                SUM(CASE WHEN is_discounted = 0 THEN quantity ELSE 0 END) AS qty_normal,
                COUNT(CASE WHEN is_discounted = 1 THEN 1 END) AS lines_discounted,
                COUNT(CASE WHEN is_discounted = 0 THEN 1 END) AS lines_normal,
                SUM(CASE WHEN is_discounted = 1 THEN revenue ELSE 0 END) AS revenue_discounted,
                SUM(CASE WHEN is_discounted = 0 THEN revenue ELSE 0 END) AS revenue_normal,
                SUM(CASE WHEN is_discounted = 1 THEN discount_amount ELSE 0 END) AS total_discount
            FROM product_lines
            GROUP BY product_id
            HAVING lines_discounted >= ? AND lines_normal >= ?
        )
        SELECT
            COALESCE(p.product_name, 'Product ' || ps.product_id::VARCHAR) AS product_name,
            ps.qty_discounted,
            ps.qty_normal,
            ps.lines_discounted,
            ps.lines_normal,
            ROUND(ps.qty_discounted * 1.0 / ps.lines_discounted, 2) AS avg_qty_discounted,
            ROUND(ps.qty_normal * 1.0 / ps.lines_normal, 2) AS avg_qty_normal,
            ROUND((ps.qty_discounted * 1.0 / ps.lines_discounted) / NULLIF(ps.qty_normal * 1.0 / ps.lines_normal, 0) - 1, 4) AS uplift_pct,
            ps.revenue_discounted,
            ps.revenue_normal,
            ps.total_discount
        FROM product_stats ps
        LEFT JOIN dim_products p ON ps.product_id = p.product_id
        WHERE ps.qty_normal > 0
        ORDER BY ps.qty_discounted DESC
        LIMIT ?
        """)
        params = [start_date, end_date, int(min_lines), int(min_lines), int(limit)]
        t0 = time.time()
        result = conn.execute(q, params).fetchdf()
        logger.info("[TIMING] query_discount_impact: %.3fs", time.time() - t0)
        return result


def query_market_basket_pairs(start_date, end_date, top_n=100, limit=20):
    with _query_conn() as conn:
        q = ("""
        WITH barcoded_sales AS (
            SELECT s.*
            FROM fact_sales s
            JOIN dim_products p ON s.product_id = p.product_id
            WHERE p.product_barcode IS NOT NULL AND p.product_barcode != ''
              AND s.date >= ? AND s.date < ? + INTERVAL 1 DAY
        ),
        total_orders AS (
            SELECT COUNT(DISTINCT order_id) AS n_orders
            FROM barcoded_sales
        ),
        top_products AS (
            SELECT product_id, SUM(quantity) AS total_qty
            FROM barcoded_sales
            GROUP BY product_id
            ORDER BY total_qty DESC
            LIMIT ?
        ),
        product_orders AS (
            SELECT product_id, COUNT(DISTINCT order_id) AS order_count
            FROM barcoded_sales
            GROUP BY product_id
        ),
        basket_pairs AS (
            SELECT
                a.product_id AS product_a,
                b.product_id AS product_b,
                COUNT(DISTINCT a.order_id) AS pair_count,
                (SELECT n_orders FROM total_orders) AS total_orders,
                po_a.order_count AS order_count_a,
                po_b.order_count AS order_count_b
            FROM barcoded_sales a
            JOIN barcoded_sales b ON a.order_id = b.order_id AND a.product_id < b.product_id
            JOIN top_products t1 ON a.product_id = t1.product_id
            JOIN top_products t2 ON b.product_id = t2.product_id
            JOIN product_orders po_a ON a.product_id = po_a.product_id
            JOIN product_orders po_b ON b.product_id = po_b.product_id
            GROUP BY a.product_id, b.product_id, po_a.order_count, po_b.order_count
        )
        SELECT
            COALESCE(pa.product_name, 'Product ' || bp.product_a::VARCHAR) AS product_a_name,
            COALESCE(pb.product_name, 'Product ' || bp.product_b::VARCHAR) AS product_b_name,
            bp.pair_count,
            ROUND(bp.pair_count * 100.0 / bp.total_orders, 2) AS support_pct,
            ROUND(bp.pair_count * 1.0 / LEAST(bp.order_count_a, bp.order_count_b), 4) AS confidence,
            ROUND((bp.pair_count * bp.total_orders) * 1.0 / (bp.order_count_a * bp.order_count_b), 2) AS lift
        FROM basket_pairs bp
        LEFT JOIN dim_products pa ON bp.product_a = pa.product_id
        LEFT JOIN dim_products pb ON bp.product_b = pb.product_id
        ORDER BY bp.pair_count DESC
        LIMIT ?
        """)
        params = [
            start_date, end_date,   # barcoded_sales date filter
            int(top_n),             # top_products limit
            int(limit),             # final limit
        ]
        t0 = time.time()
        result = conn.execute(q, params).fetchdf()
        logger.info("[TIMING] query_market_basket_pairs: %.3fs", time.time() - t0)
        return result


def query_vendor_performance_summary(start_date, end_date, limit=20):
    with _query_conn() as conn:
        agg_count = 0
        try:
            agg_count = conn.execute(
                """
                SELECT COUNT(*)
                FROM agg_vendor_company_daily
                WHERE date >= ? AND date < ? + INTERVAL 1 DAY
                """,
                [start_date, end_date],
            ).fetchone()[0]
        except Exception:
            agg_count = 0

        if agg_count and agg_count > 0:
            q = ("""
            WITH vendor_period AS (
                SELECT
                    vendor_company_id AS vendor_id,
                    vendor_company_name AS vendor_name,
                    CAST(SUM(po_count) AS BIGINT) AS total_orders,
                    SUM(total_po_value) AS total_po_value,
                    SUM(total_ordered_qty) AS total_ordered_qty,
                    SUM(total_received_qty) AS total_received_qty,
                    CASE WHEN SUM(total_ordered_qty) > 0
                         THEN SUM(total_received_qty) / SUM(total_ordered_qty)
                         ELSE 0 END AS service_level,
                    CASE WHEN SUM(lead_time_po_count) > 0
                         THEN SUM(lead_time_days_sum) / SUM(lead_time_po_count)
                         ELSE 0 END AS avg_lead_time_days,
                    CAST(SUM(lead_time_po_count) AS BIGINT) AS lead_time_po_count,
                    SUM(total_bill_value) AS total_bill_value,
                    CAST(SUM(bill_count) AS BIGINT) AS total_bills
                FROM agg_vendor_company_daily
                WHERE date >= ? AND date < ? + INTERVAL 1 DAY
                GROUP BY vendor_company_id, vendor_company_name
                HAVING total_orders >= 1
            ),
            grand AS (
                SELECT SUM(total_po_value) AS grand_total FROM vendor_period
            )
            SELECT vendor_name,
                   total_orders,
                   total_po_value,
                   total_ordered_qty,
                   total_received_qty,
                   service_level,
                   avg_lead_time_days,
                   lead_time_po_count,
                   total_bill_value,
                   total_bills,
                   CASE WHEN grand.grand_total > 0 THEN ROUND(total_po_value * 100.0 / grand.grand_total, 2) ELSE 0 END AS concentration_pct
            FROM vendor_period
            CROSS JOIN grand
            ORDER BY total_po_value DESC
            LIMIT ?
            """)
            params = [start_date, end_date, int(limit)]
        else:
            q = ("""
        WITH vendor_dim AS (
            SELECT
                v.partner_id,
                COALESCE(
                    NULLIF(v.commercial_partner_id, 0),
                    NULLIF(v.parent_partner_id, 0),
                    v.partner_id
                ) AS vendor_company_id,
                COALESCE(
                    NULLIF(v.commercial_partner_name, ''),
                    commercial.partner_name,
                    NULLIF(v.parent_partner_name, ''),
                    parent.partner_name,
                    NULLIF(v.partner_name, '')
                ) AS vendor_company_name
            FROM dim_partners v
            LEFT JOIN dim_partners commercial ON v.commercial_partner_id = commercial.partner_id
            LEFT JOIN dim_partners parent ON v.parent_partner_id = parent.partner_id
        ),
        po_agg AS (
            SELECT
                   COALESCE(NULLIF(p.vendor_commercial_partner_id, 0), vendor.vendor_company_id, p.vendor_id) AS vendor_id,
                   COALESCE(NULLIF(p.vendor_commercial_partner_name, ''), vendor.vendor_company_name, 'Vendor ' || p.vendor_id::VARCHAR) AS vendor_name,
                   COUNT(DISTINCT p.order_id) AS total_orders,
                   SUM(COALESCE(l.price_subtotal, 0)) AS total_po_value,
                   SUM(COALESCE(l.product_qty, 0)) AS total_ordered_qty,
                   SUM(COALESCE(l.qty_received, 0)) AS total_received_qty
            FROM fact_purchase_orders p
            LEFT JOIN fact_purchase_order_lines l ON p.order_id = l.order_id
            LEFT JOIN vendor_dim vendor ON p.vendor_id = vendor.partner_id
            WHERE p.date >= ? AND p.date < ? + INTERVAL 1 DAY
            GROUP BY 1, 2
            HAVING total_orders >= 1
        ),
        bill_agg AS (
            SELECT
                   COALESCE(NULLIF(fp.vendor_commercial_partner_id, 0), vendor.vendor_company_id, fp.vendor_id) AS vendor_id,
                   SUM(actual_price * quantity) AS total_bill_value,
                   COUNT(DISTINCT move_id) AS total_bills
            FROM fact_purchases fp
            LEFT JOIN vendor_dim vendor ON fp.vendor_id = vendor.partner_id
            WHERE date >= ? AND date < ? + INTERVAL 1 DAY
            GROUP BY 1
        ),
        lead_agg AS (
            SELECT
                   COALESCE(NULLIF(po.vendor_commercial_partner_id, 0), vendor.vendor_company_id, po.vendor_id) AS vendor_id,
                   AVG(DATE_DIFF('day', po.date, bill.date)) AS avg_lead_time_days,
                   COUNT(DISTINCT po.order_id) AS lead_time_po_count
            FROM fact_purchase_orders po
            JOIN fact_purchases bill ON po.order_id = bill.purchase_order_id
            LEFT JOIN vendor_dim vendor ON po.vendor_id = vendor.partner_id
            WHERE po.date >= ? AND po.date < ? + INTERVAL 1 DAY
              AND bill.date IS NOT NULL
            GROUP BY 1
        ),
        grand AS (
            SELECT SUM(total_po_value) AS grand_total FROM po_agg
        )
        SELECT po.vendor_name,
               po.total_orders,
               po.total_po_value,
               po.total_ordered_qty,
               po.total_received_qty,
               CASE WHEN po.total_ordered_qty > 0 THEN po.total_received_qty / po.total_ordered_qty ELSE 0 END AS service_level,
               COALESCE(lead.avg_lead_time_days, 0) AS avg_lead_time_days,
               COALESCE(lead.lead_time_po_count, 0) AS lead_time_po_count,
               COALESCE(bill.total_bill_value, 0) AS total_bill_value,
               COALESCE(bill.total_bills, 0) AS total_bills,
               CASE WHEN grand.grand_total > 0 THEN ROUND(po.total_po_value * 100.0 / grand.grand_total, 2) ELSE 0 END AS concentration_pct
        FROM po_agg po
        LEFT JOIN bill_agg bill ON po.vendor_id = bill.vendor_id
        LEFT JOIN lead_agg lead ON po.vendor_id = lead.vendor_id
        CROSS JOIN grand
        ORDER BY po.total_po_value DESC
        LIMIT ?

            """)
            params = [start_date, end_date, start_date, end_date, start_date, end_date, int(limit)]

        t0 = time.time()
        result = conn.execute(q, params).fetchdf()
        logger.info("[TIMING] query_vendor_performance_summary: %.3fs", time.time() - t0)
        return result


def query_vendor_lead_time(start_date, end_date, limit=20):
    with _query_conn() as conn:
        q = ("""
        WITH vendor_dim AS (
            SELECT
                v.partner_id,
                COALESCE(
                    NULLIF(v.commercial_partner_id, 0),
                    NULLIF(v.parent_partner_id, 0),
                    v.partner_id
                ) AS vendor_company_id,
                COALESCE(
                    NULLIF(v.commercial_partner_name, ''),
                    commercial.partner_name,
                    NULLIF(v.parent_partner_name, ''),
                    parent.partner_name,
                    NULLIF(v.partner_name, '')
                ) AS vendor_company_name
            FROM dim_partners v
            LEFT JOIN dim_partners commercial ON v.commercial_partner_id = commercial.partner_id
            LEFT JOIN dim_partners parent ON v.parent_partner_id = parent.partner_id
        )
        SELECT COALESCE(NULLIF(po.vendor_commercial_partner_name, ''), vendor.vendor_company_name, 'Vendor ' || po.vendor_id::VARCHAR) AS vendor_name,
               AVG(DATE_DIFF('day', po.date, bill.date)) AS avg_lead_time_days,
               COUNT(DISTINCT po.order_id) AS po_count
        FROM fact_purchase_orders po
        JOIN fact_purchases bill ON po.order_id = bill.purchase_order_id
        LEFT JOIN vendor_dim vendor ON po.vendor_id = vendor.partner_id
        WHERE po.date >= ? AND po.date < ? + INTERVAL 1 DAY
          AND bill.date IS NOT NULL
        GROUP BY COALESCE(NULLIF(po.vendor_commercial_partner_id, 0), vendor.vendor_company_id, po.vendor_id), 1
        HAVING po_count >= 1
        ORDER BY avg_lead_time_days ASC
        LIMIT ?
        """)
        params = [start_date, end_date, int(limit)]
        t0 = time.time()
        result = conn.execute(q, params).fetchdf()
        logger.info("[TIMING] query_vendor_lead_time: %.3fs", time.time() - t0)
        return result


def query_vendor_cost_trend(start_date, end_date, limit=20):
    with _query_conn() as conn:
        q = ("""
        WITH vendor_dim AS (
            SELECT
                v.partner_id,
                COALESCE(
                    NULLIF(v.commercial_partner_id, 0),
                    NULLIF(v.parent_partner_id, 0),
                    v.partner_id
                ) AS vendor_company_id,
                COALESCE(
                    NULLIF(v.commercial_partner_name, ''),
                    commercial.partner_name,
                    NULLIF(v.parent_partner_name, ''),
                    parent.partner_name,
                    NULLIF(v.partner_name, '')
                ) AS vendor_company_name
            FROM dim_partners v
            LEFT JOIN dim_partners commercial ON v.commercial_partner_id = commercial.partner_id
            LEFT JOIN dim_partners parent ON v.parent_partner_id = parent.partner_id
        )
        SELECT COALESCE(NULLIF(po.vendor_commercial_partner_name, ''), vendor.vendor_company_name, 'Vendor ' || po.vendor_id::VARCHAR) AS vendor_name,
               DATE_TRUNC('month', po.date) AS month,
               AVG(l.price_unit) AS avg_price_unit,
               SUM(l.price_subtotal) AS total_value,
               COUNT(*) AS line_count
        FROM fact_purchase_orders po
        JOIN fact_purchase_order_lines l ON po.order_id = l.order_id
        LEFT JOIN vendor_dim vendor ON po.vendor_id = vendor.partner_id
        WHERE po.date >= ? AND po.date < ? + INTERVAL 1 DAY
        GROUP BY COALESCE(NULLIF(po.vendor_commercial_partner_id, 0), vendor.vendor_company_id, po.vendor_id), 1, DATE_TRUNC('month', po.date)
        HAVING line_count >= 1
        ORDER BY month DESC, total_value DESC
        LIMIT ?
        """)
        params = [start_date, end_date, int(limit)]
        t0 = time.time()
        result = conn.execute(q, params).fetchdf()
        logger.info("[TIMING] query_vendor_cost_trend: %.3fs", time.time() - t0)
        return result


def query_sales_by_product_duckdb(start_date, end_date):
    with _query_conn() as conn:
        path = DATA_LAKE_ROOT + '/star-schema/agg_sales_daily_by_product/**/*.parquet'
        q = ("SELECT product_id, SUM(quantity) AS units_sold, SUM(revenue) AS revenue"
             " FROM read_parquet('" + path + "', hive_partitioning=1)"
             " WHERE date >= ? AND date <= ?"
             " GROUP BY product_id LIMIT 5000")
        t0 = time.time()
        df = conn.execute(q, [start_date, end_date]).fetchdf()
        logger.info("[TIMING] query_sales_by_product_duckdb: %.3fs", time.time() - t0)
        return df
