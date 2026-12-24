"""Pure cleaning/validation transform for the sales star-schema ETL.

Kept free of Airflow, boto3 and psycopg2 imports so the data-quality gate
and normalization rules can be unit-tested without the full stack
(see tests/test_sales_transform.py).
"""

import pandas as pd


class DataQualityError(ValueError):
    """Raised when raw sales data breaches the data-quality gate."""


STRING_COLUMNS = [
    "transaction_id",
    "customer_id",
    "customer_region",
    "product_id",
    "product_category",
]


def clean_sales_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Validate and normalize a raw sales frame.

    Hard gate: any null ``transaction_total`` fails the whole batch.
    Otherwise duplicates are dropped by transaction_id, string keys are
    stripped, mixed date formats are normalized to ISO dates with an
    integer ``date_key``, and numeric columns are typed and rounded.
    """
    # --- HARD DATA QUALITY GATE ---
    null_financials = df["transaction_total"].isna().sum()
    if null_financials > 0:
        bad_txns = df[df["transaction_total"].isna()]["transaction_id"].tolist()
        raise DataQualityError(
            f"DATA QUALITY GATE BREACH: Found {null_financials} null value(s) in "
            f"'transaction_total'. Offending transaction IDs: {bad_txns}"
        )

    # --- CLEANING & NORMALIZATION ---
    # 1. Deduplicate based on primary transaction identifier
    df = df.drop_duplicates(subset=["transaction_id"], keep="first").copy()

    # 2. Strip whitespace and standardize casing on string keys
    for col in STRING_COLUMNS:
        df[col] = df[col].astype(str).str.strip()

    # 3. Normalize mixed date formats into ISO YYYY-MM-DD and integer date_key
    df["full_date"] = pd.to_datetime(df["transaction_date"], format="mixed").dt.date
    df["date_key"] = pd.to_datetime(df["full_date"]).dt.strftime("%Y%m%d").astype(int)

    # 4. Enforce numeric types
    df["quantity"] = df["quantity"].astype(int)
    df["unit_price"] = df["unit_price"].astype(float).round(2)
    df["transaction_total"] = df["transaction_total"].astype(float).round(2)

    return df
