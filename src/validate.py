"""
validate.py
-----------
Stage 2: Schema enforcement, null checks, and type validation.
Raises ValueError if data quality thresholds are not met — causing the
Airflow DAG to fail early rather than propagate bad data downstream.
"""

import logging
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Expected schema: column name → expected dtype keyword
EXPECTED_SCHEMA = {
    "record_id":    "int",
    "date":         "object",   # will be cast to datetime
    "department":   "object",
    "amount":       "float",
    "status":       "object",
    "region":       "object",
}

# Max allowed null percentage per column (0.05 = 5%)
NULL_THRESHOLD = 0.05

# Allowed values for categorical columns
ALLOWED_STATUS_VALUES = {"active", "inactive", "pending", "closed"}


def check_schema(df: pd.DataFrame) -> None:
    """Verify all expected columns are present."""
    missing = [col for col in EXPECTED_SCHEMA if col not in df.columns]
    if missing:
        raise ValueError(f"Schema validation failed. Missing columns: {missing}")
    logger.info("Schema check passed.")


def check_nulls(df: pd.DataFrame) -> None:
    """Fail if any column exceeds the allowed null threshold."""
    null_rates = df.isnull().mean()
    violations = null_rates[null_rates > NULL_THRESHOLD]
    if not violations.empty:
        raise ValueError(
            f"Null check failed. Columns exceeding {NULL_THRESHOLD*100:.0f}% nulls:\n{violations}"
        )
    logger.info(f"Null check passed. Max null rate: {null_rates.max():.2%}")


def check_types(df: pd.DataFrame) -> pd.DataFrame:
    """Attempt type coercions and raise on failure."""
    try:
        df["record_id"] = df["record_id"].astype(int)
        df["date"]      = pd.to_datetime(df["date"])
        df["amount"]    = df["amount"].astype(float)
    except Exception as e:
        raise ValueError(f"Type validation failed: {e}")
    logger.info("Type checks passed.")
    return df


def check_categoricals(df: pd.DataFrame) -> None:
    """Ensure categorical columns contain only allowed values."""
    invalid = df[~df["status"].str.lower().isin(ALLOWED_STATUS_VALUES)]["status"].unique()
    if len(invalid) > 0:
        raise ValueError(f"Invalid status values found: {invalid}")
    logger.info("Categorical checks passed.")


def check_duplicates(df: pd.DataFrame) -> None:
    """Warn on duplicate record IDs."""
    dupe_count = df["record_id"].duplicated().sum()
    if dupe_count > 0:
        logger.warning(f"{dupe_count:,} duplicate record_id values found — will be deduplicated in transform step.")
    else:
        logger.info("No duplicate record IDs found.")


def run_validation(df: pd.DataFrame) -> pd.DataFrame:
    """
    Run all validation checks. Returns the cleaned/coerced DataFrame
    if all checks pass, otherwise raises ValueError.

    Args:
        df: Raw DataFrame from the ingest stage.

    Returns:
        Validated and type-coerced DataFrame.
    """
    logger.info(f"Starting validation on {len(df):,} rows.")
    check_schema(df)
    check_nulls(df)
    df = check_types(df)
    check_categoricals(df)
    check_duplicates(df)
    logger.info("All validation checks passed.")
    return df


if __name__ == "__main__":
    # Local test with sample data
    sample = pd.DataFrame({
        "record_id":  [1, 2, 3],
        "date":       ["2024-01-01", "2024-01-02", "2024-01-03"],
        "department": ["Finance", "HR", "Ops"],
        "amount":     [1000.0, 250.5, 780.0],
        "status":     ["active", "inactive", "pending"],
        "region":     ["North", "South", "East"],
    })
    validated_df = run_validation(sample)
    print(validated_df.dtypes)
