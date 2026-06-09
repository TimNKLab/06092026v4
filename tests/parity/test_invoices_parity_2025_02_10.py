
import os
import sys

# Set DATA_LAKE_ROOT BEFORE importing anything
os.environ['DATA_LAKE_ROOT'] = os.path.join(os.getcwd(), 'data-lake')

import tempfile
import polars as pl
from polars.testing import assert_frame_equal
from datetime import date
from unittest.mock import patch, MagicMock

# Define the OLD logic inline here (was previously copied from the legacy etl_tasks.py,
# which has since been removed). This frozen copy is the parity baseline vs the modular path.
def clean_purchase_invoice_lines_OLD(raw_file_path, target_date):
    # This is the original logic verbatim
    base = (
        pl.scan_parquet(raw_file_path)
        .with_columns(
            pl.col('move_date')
                .cast(pl.Utf8, strict=False)
                .str.strptime(pl.Date, '%Y-%m-%d', strict=False)
                .alias('date'),
            pl.col('move_id', 'vendor_id', 'purchase_order_id', 'move_line_id', 'product_id', 'tax_id')
                .cast(pl.Int64, strict=False),
            pl.col('move_name', 'vendor_name', 'purchase_order_name').cast(pl.Utf8, strict=False).fill_null(''),
            pl.col('price_unit', 'quantity').cast(pl.Float64, strict=False).fill_null(0),
            pl.col('tax_ids_json').cast(pl.Utf8, strict=False).fill_null('[]'),
        )
        .select([
            'date',
            'move_id',
            'move_name',
            'vendor_id',
            'vendor_name',
            'purchase_order_id',
            'purchase_order_name',
            'move_line_id',
            'product_id',
            'price_unit',
            'quantity',
            'tax_id',
            'tax_ids_json',
        ])
    )

    line_totals = base.with_columns([
        (pl.col('price_unit') * pl.col('quantity')).alias('line_total'),
    ])

    discount_by_move = line_totals.group_by('move_id').agg([
        pl.when(pl.col('price_unit') >= 0)
        .then(pl.col('line_total'))
        .otherwise(0)
        .sum()
        .alias('gross_amount'),
        pl.when(pl.col('price_unit') < 0)
        .then(pl.col('line_total'))
        .otherwise(0)
        .sum()
        .alias('discount_amount'),
    ])

    df_clean = (
        line_totals
        .join(discount_by_move, on='move_id', how='left')
        .with_columns(
            pl.when(pl.col('gross_amount') != 0)
            .then(pl.col('discount_amount') / pl.col('gross_amount'))
            .otherwise(0.0)
            .alias('discount_pct')
        )
        .with_columns(
            pl.when(pl.col('price_unit') < 0)
            .then(0.0)
            .otherwise(pl.col('price_unit') * (1 + pl.col('discount_pct')))
            .alias('actual_price')
        )
        .select([
            'date',
            'move_id',
            'move_name',
            'vendor_id',
            'vendor_name',
            'purchase_order_id',
            'purchase_order_name',
            'move_line_id',
            'product_id',
            'price_unit',
            'actual_price',
            'quantity',
            'tax_id',
            'tax_ids_json',
        ])
    )
    return df_clean.collect()

# Add project root to path
sys.path.insert(0, os.path.abspath('.'))
from etl.transform.invoices import clean_purchase_invoice_lines as clean_purchase_new

def test_purchase_parity_2025_02_10():
    target_date = "2025-02-10"
    
    # 1. Create mock raw data for Move ID 102886 (20% discount)
    raw_data = pl.DataFrame({
        'move_date': [target_date] * 3,
        'move_id': [102886] * 3,
        'move_name': ['BILL/2025/02/001'] * 3,
        'vendor_id': [501] * 3,
        'vendor_name': ['Vendor A'] * 3,
        'purchase_order_id': [1001] * 3,
        'purchase_order_name': ['PO/001'] * 3,
        'move_line_id': [1, 2, 3],
        'product_id': [101, 102, 999], 
        'price_unit': [1000.0, 500.0, -20000.0],
        'quantity': [50.0, 100.0, 1.0],
        'tax_id': [5, 5, 5],
        'tax_ids_json': ['[]'] * 3
    })
    
    with tempfile.TemporaryDirectory() as tmpdir:
        raw_path = os.path.join(tmpdir, "raw.parquet")
        raw_data.write_parquet(raw_path)
        
        # 2. Run OLD logic (directly)
        old_df = clean_purchase_invoice_lines_OLD(raw_path, target_date)
            
        # 3. Run NEW logic
        new_clean_dir = os.path.join(tmpdir, "new_clean")
        os.makedirs(new_clean_dir, exist_ok=True)
        
        with patch('etl.transform.invoices.CLEAN_PURCHASES_PATH', new_clean_dir), \
             patch('etl.transform.invoices.atomic_write_parquet', lambda df, path: df.write_parquet(path)):
            new_result_path = clean_purchase_new(raw_path, target_date)
            new_df = pl.read_parquet(new_result_path)
            
        # 4. Compare
        print(f"Old rows: {len(old_df)}, New rows: {len(new_df)}")
        
        # Check specific Move ID 102886
        # Gross = 100,000, Discount = -20,000, Pct = -0.2, Multiplier = 0.8
        
        print("\nChecking Product 101 Actual Price:")
        old_p101 = old_df.filter(pl.col('product_id') == 101)['actual_price'][0]
        new_p101 = new_df.filter(pl.col('product_id') == 101)['actual_price'][0]
        print(f"Old: {old_p101}, New: {new_p101}")
        assert old_p101 == new_p101 == 800.0
        
        print("\nChecking Product 102 Actual Price:")
        old_p102 = old_df.filter(pl.col('product_id') == 102)['actual_price'][0]
        new_p102 = new_df.filter(pl.col('product_id') == 102)['actual_price'][0]
        print(f"Old: {old_p102}, New: {new_p102}")
        assert old_p102 == new_p102 == 400.0
        
        # Check discount item (999) - actual_price should be 0.0
        print("\nChecking Discount Item 999 Actual Price:")
        new_p999 = new_df.filter(pl.col('product_id') == 999)['actual_price'][0]
        print(f"New: {new_p999}")
        assert new_p999 == 0.0

        # Full DataFrame equality (excluding the output file path differences)
        assert_frame_equal(old_df, new_df)
        print("\n✅ Parity Test PASSED: Old and New invoice logic are identical for 2025-02-10")

if __name__ == "__main__":
    try:
        test_purchase_parity_2025_02_10()
    except Exception as e:
        print(f"\n❌ Parity Test FAILED: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
