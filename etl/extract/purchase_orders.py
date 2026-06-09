"""Purchase order extraction for Vendor Performance.

Extracts purchase.order headers and purchase.order.line records.
Used for service level, lead time, and cost trend analysis.
"""
import logging
from datetime import datetime, date
from typing import Dict, List, Any

from etl.odoo_helpers import safe_extract_m2o, safe_float, extract_o2m_ids
from etl.odoo_pool import get_pooled_odoo_connection

logger = logging.getLogger(__name__)


def extract_purchase_orders_impl(target_date: str) -> Dict[str, Any]:
    """Extract purchase.order headers and lines for a target date."""
    target_dt = date.fromisoformat(target_date)

    with get_pooled_odoo_connection() as odoo:
        start_dt = datetime.combine(target_dt, datetime.min.time())
        end_dt = start_dt.replace(hour=23, minute=59, second=59)

        PurchaseOrder = odoo.env['purchase.order']
        PurchaseOrderLine = odoo.env['purchase.order.line']

        if PurchaseOrder is None:
            logger.warning("Missing required Odoo model: purchase.order")
            return {'orders': [], 'lines': [], 'target_date': target_date}

        # Filter by date_approve (confirmation date) if available; fallback to date_order
        domain = [
            ('state', 'in', ['purchase', 'done']),
        ]
        # Prefer date_approve, but if field missing Odoo will error; try safe approach:
        try:
            domain.append(('date_approve', '>=', start_dt.strftime('%Y-%m-%d %H:%M:%S')))
            domain.append(('date_approve', '<=', end_dt.strftime('%Y-%m-%d %H:%M:%S')))
        except Exception:
            domain.append(('date_order', '>=', start_dt.strftime('%Y-%m-%d %H:%M:%S')))
            domain.append(('date_order', '<=', end_dt.strftime('%Y-%m-%d %H:%M:%S')))

        order_fields = [
            'id', 'name', 'partner_id', 'date_approve', 'date_order',
            'state', 'currency_id', 'order_line',
        ]

        orders = PurchaseOrder.search_read(domain, order_fields)
        if not orders:
            logger.info(f"No purchase.order found for {target_date}")
            return {'orders': [], 'lines': [], 'target_date': target_date}

        logger.info(f"Fetched {len(orders)} purchase.orders for {target_date}")

        # Collect line IDs
        line_ids = set()
        for order in orders:
            line_ids.update(extract_o2m_ids(order.get('order_line')))

        lines = []
        if line_ids and PurchaseOrderLine is not None:
            line_fields = [
                'id', 'order_id', 'product_id', 'product_qty',
                'qty_received', 'price_unit', 'price_subtotal', 'date_planned',
            ]
            try:
                line_recs = PurchaseOrderLine.read(list(line_ids), line_fields)
                for line in line_recs:
                    lines.append({
                        'line_id': line.get('id'),
                        'order_id': safe_extract_m2o(line.get('order_id')),
                        'product_id': safe_extract_m2o(line.get('product_id')),
                        'product_qty': safe_float(line.get('product_qty')),
                        'qty_received': safe_float(line.get('qty_received')),
                        'price_unit': safe_float(line.get('price_unit')),
                        'price_subtotal': safe_float(line.get('price_subtotal')),
                        'date_planned': line.get('date_planned'),
                    })
            except Exception as e:
                logger.error(f"Error reading purchase.order.line: {e}")

        processed_orders = []
        for order in orders:
            oid = order.get('id')
            if not isinstance(oid, int):
                continue
            processed_orders.append({
                'order_id': oid,
                'order_ref': order.get('name'),
                'vendor_id': safe_extract_m2o(order.get('partner_id')),
                'date_approve': order.get('date_approve'),
                'date_order': order.get('date_order'),
                'state': order.get('state'),
                'currency_id': safe_extract_m2o(order.get('currency_id')),
            })

        return {
            'orders': processed_orders,
            'lines': lines,
            'target_date': target_date,
            'count': len(processed_orders),
        }
