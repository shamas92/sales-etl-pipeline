"""Unit tests for dags/sales_transform.clean_sales_frame.

Run from the repo root:  python -m unittest discover -s tests -v
Requires only pandas (no Airflow/boto3/psycopg2).
"""

import io
import os
import sys
import unittest
from datetime import date

import pandas as pd

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "dags")
)

from sales_transform import DataQualityError, clean_sales_frame  # noqa: E402

# Same messy shape the DAG's seed task lands in MinIO: duplicate row,
# whitespace-padded customer_id, three different date formats.
RAW_CSV = (
    "transaction_id,transaction_date,customer_id,customer_region,product_id,"
    "product_category,quantity,unit_price,transaction_total\n"
    "TXN-1001,2026/10/15, CUST-01 ,EU-Central,PROD-99,Electronics,2,199.99,399.98\n"
    "TXN-1001,2026/10/15, CUST-01 ,EU-Central,PROD-99,Electronics,2,199.99,399.98\n"
    "TXN-1002,15-10-2026,CUST-02,NA-East,PROD-42,Hardware,1,89.50,89.50\n"
    "TXN-1003,Oct 15 2026,CUST-03,EU-West,PROD-15,Peripherals,3,150.00,450.00\n"
)


def raw_frame(csv_text=RAW_CSV):
    return pd.read_csv(io.StringIO(csv_text))


class CleanSalesFrameTest(unittest.TestCase):
    def test_deduplicates_by_transaction_id(self):
        cleaned = clean_sales_frame(raw_frame())
        self.assertEqual(
            cleaned["transaction_id"].tolist(), ["TXN-1001", "TXN-1002", "TXN-1003"]
        )

    def test_strips_whitespace_from_string_keys(self):
        cleaned = clean_sales_frame(raw_frame())
        self.assertEqual(cleaned.iloc[0]["customer_id"], "CUST-01")

    def test_normalizes_mixed_date_formats(self):
        cleaned = clean_sales_frame(raw_frame())
        self.assertEqual(
            cleaned["full_date"].tolist(), [date(2026, 10, 15)] * 3
        )
        self.assertEqual(cleaned["date_key"].tolist(), [20261015] * 3)

    def test_enforces_numeric_types(self):
        cleaned = clean_sales_frame(raw_frame())
        self.assertEqual(cleaned["quantity"].tolist(), [2, 1, 3])
        self.assertEqual(cleaned["transaction_total"].tolist(), [399.98, 89.50, 450.00])

    def test_null_transaction_total_breaches_quality_gate(self):
        bad_csv = RAW_CSV.replace(",450.00\n", ",\n")
        with self.assertRaises(DataQualityError) as ctx:
            clean_sales_frame(raw_frame(bad_csv))
        self.assertIn("DATA QUALITY GATE BREACH", str(ctx.exception))
        self.assertIn("TXN-1003", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
