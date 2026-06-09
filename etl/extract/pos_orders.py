"""POS order header extraction — revenue source of truth for Executive.

Extracts pos.order *header* fields (not line-level) to match Odoo dashboard
revenue: ``amount_paid`` is the authoritative revenue figure.
"""
import json
import logging
from datetime import datetime, date
from typing import Dict, List, Set, Any

from etl.odoo_helpers import (
    batch_ids, safe_extract_m2o, safe_float,
    extract_o2m_ids,
)
from etl.odoo_pool import get_pooled_odoo_connection

logger = logging.getLogger(__name__)


def extract_pos_orders_impl(target_date: str) -> Dict[str, Any]:
    """Extract POS order headers with aggregated payment methods."""
    target_dt = date.fromisoformat(target_date)

    with get_pooled_odoo_connection() as odoo:
        start_dt = datetime.combine(target_dt, datetime.min.time())
        end_dt = start_dt.replace(hour=23, minute=59, second=59)

        PosOrder = odoo.env['pos.order']
        PosPayment = odoo.env['pos.payment']

        if PosOrder is None:
            logger.warning("Missing required Odoo model: pos.order")
            return {'orders': [], 'target_date': target_date}

        domain = [
            ('date_order', '>=', start_dt.strftime('%Y-%m-%d %H:%M:%S')),
            ('date_order', '<=', end_dt.strftime('%Y-%m-%d %H:%M:%S')),
        ]

        order_fields = [
            'id', 'name', 'date_order', 'config_id', 'employee_id',
            'partner_id', 'amount_total', 'amount_tax', 'amount_paid',
            'amount_return', 'state', 'payment_ids',
        ]

        orders = PosOrder.search_read(domain, order_fields)
        if not orders:
            logger.info(f"No pos.order found for {target_date}")
            return {'orders': [], 'target_date': target_date}

        logger.info(f"Fetched {len(orders)} POS orders for {target_date}")

        # --- Batch-read payment methods ---
        payment_ids: Set[int] = set()
        payment_id_to_order_id: Dict[int, int] = {}

        for order in orders:
            for pid in extract_o2m_ids(order.get('payment_ids')):
                payment_ids.add(pid)
                payment_id_to_order_id[pid] = order['id']

        payment_method_ids_by_order: Dict[int, List[int]] = {}
        if payment_ids and PosPayment is not None:
            pay_fields = ['id', 'pos_order_id', 'payment_method_id']
            for batch in batch_ids(payment_ids):
                try:
                    pay_recs = PosPayment.read(batch, pay_fields)
                except Exception as e:
                    logger.error(f"Error reading pos.payment batch: {e}")
                    continue

                for pay in pay_recs:
                    pid = pay.get('id')
                    if not isinstance(pid, int):
                        continue
                    oid = payment_id_to_order_id.get(pid)
                    if not isinstance(oid, int):
                        continue
                    method_id = safe_extract_m2o(pay.get('payment_method_id'))
                    if isinstance(method_id, int):
                        payment_method_ids_by_order.setdefault(oid, []).append(method_id)

        # --- Build header rows ---
        processed_orders: List[Dict[str, Any]] = []
        for order in orders:
            oid = order.get('id')
            if not isinstance(oid, int):
                continue

            method_ids = sorted(set(
                m for m in payment_method_ids_by_order.get(oid, [])
                if isinstance(m, int)
            ))

            processed_orders.append({
                'order_id': oid,
                'order_ref': order.get('name'),
                'date_order': order.get('date_order'),
                'pos_config_id': safe_extract_m2o(order.get('config_id')),
                'cashier_id': safe_extract_m2o(order.get('employee_id')),
                'customer_id': safe_extract_m2o(order.get('partner_id')),
                'amount_total': safe_float(order.get('amount_total')),
                'amount_tax': safe_float(order.get('amount_tax')),
                'amount_paid': safe_float(order.get('amount_paid')),
                'amount_return': safe_float(order.get('amount_return')),
                'state': order.get('state'),
                'payment_method_ids': json.dumps(method_ids),
            })

        return {
            'orders': processed_orders,
            'target_date': target_date,
            'count': len(processed_orders),
        }
