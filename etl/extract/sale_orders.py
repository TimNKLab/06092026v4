"""Sale order header extraction for Executive revenue.

Extracts sale.order headers to match Odoo dashboard revenue.
Authoritative figure: ``amount_total``.
"""
import logging
from datetime import datetime, date
from typing import Dict, List, Any

from etl.odoo_helpers import safe_extract_m2o, safe_float
from etl.odoo_pool import get_pooled_odoo_connection

logger = logging.getLogger(__name__)


def extract_sale_orders_impl(target_date: str) -> Dict[str, Any]:
    """Extract sale.order headers for a target date."""
    target_dt = date.fromisoformat(target_date)

    with get_pooled_odoo_connection() as odoo:
        start_dt = datetime.combine(target_dt, datetime.min.time())
        end_dt = start_dt.replace(hour=23, minute=59, second=59)

        SaleOrder = odoo.env['sale.order']
        if SaleOrder is None:
            logger.warning("Missing required Odoo model: sale.order")
            return {'orders': [], 'target_date': target_date}

        domain = [
            ('date_order', '>=', start_dt.strftime('%Y-%m-%d %H:%M:%S')),
            ('date_order', '<=', end_dt.strftime('%Y-%m-%d %H:%M:%S')),
        ]

        fields = [
            'id', 'name', 'date_order', 'partner_id',
            'amount_total', 'amount_untaxed', 'amount_tax', 'state',
        ]

        orders = SaleOrder.search_read(domain, fields)
        if not orders:
            logger.info(f"No sale.order found for {target_date}")
            return {'orders': [], 'target_date': target_date}

        logger.info(f"Fetched {len(orders)} sale.orders for {target_date}")

        processed_orders: List[Dict[str, Any]] = []
        for order in orders:
            oid = order.get('id')
            if not isinstance(oid, int):
                continue

            processed_orders.append({
                'order_id': oid,
                'order_ref': order.get('name'),
                'date_order': order.get('date_order'),
                'partner_id': safe_extract_m2o(order.get('partner_id')),
                'amount_total': safe_float(order.get('amount_total')),
                'amount_untaxed': safe_float(order.get('amount_untaxed')),
                'amount_tax': safe_float(order.get('amount_tax')),
                'state': order.get('state'),
            })

        return {
            'orders': processed_orders,
            'target_date': target_date,
            'count': len(processed_orders),
        }
