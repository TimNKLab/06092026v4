#!/usr/bin/env python3
"""Test Odoo connectivity."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from odoorpc_connector import get_odoo_connection

try:
    conn = get_odoo_connection()
    print(f"Connected to Odoo: {conn}")
    print(f"DB: {conn._db}")
    # Test a simple model
    PurchaseOrder = conn.env['purchase.order']
    if PurchaseOrder is not None:
        count = PurchaseOrder.search_count([])
        print(f"purchase.order count: {count}")
    else:
        print("purchase.order model not available")
except Exception as e:
    print(f"Connection failed: {e}")
    import traceback
    traceback.print_exc()
