"""
ingest.py
---------
Stage 1: Read raw CSV data and upload to Azure Data Lake Storage (raw zone).
"""

import os
import logging
import pandas as pd
from azure.storage.blob import BlobServiceClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


AZURE_ACCOUNT_NAME = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "your_account_name")
AZURE_ACCOUNT_KEY  = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "your_account_key")
CONTAINER_NAME     = os.getenv("AZURE_CONTAINER_NAME", "datalake")
RAW_ZONE_PATH      = "raw/ngо_operations"


def get_blob_client() -> BlobServiceClient:
    """Return an authenticated Azure Blob Service client."""
    conn_str = (
        f"DefaultEndpointsProtocol=https;"
        f"AccountName={AZURE_ACCOUNT_NAME};"
        f"AccountKey={AZURE_ACCOUNT_KEY};"
        f"EndpointSuffix=core.windows.net"
    )
    return BlobServiceClient.from_connection_string(conn_str)


def read_source_data(filepath: str) -> pd.DataFrame:
    """
    Read raw CSV data from a local or remote path.

    Args:
        filepath: Path to the source CSV file.

    Returns:
        DataFrame with raw records.
    """
    logger.info(f"Reading source data from: {filepath}")
    df = pd.read_csv(filepath)
    logger.info(f"Loaded {len(df):,} rows, {df.shape[1]} columns.")
    return df


def upload_to_adls(df: pd.DataFrame, filename: str) -> str:
    """
    Upload a DataFrame as CSV to the ADLS raw zone.

    Args:
        df:       DataFrame to upload.
        filename: Target blob filename (e.g. 'operations_2024_01.csv').

    Returns:
        Full blob path of the uploaded file.
    """
    client     = get_blob_client()
    container  = client.get_container_client(CONTAINER_NAME)
    blob_path  = f"{RAW_ZONE_PATH}/{filename}"
    blob_client = container.get_blob_client(blob_path)

    csv_data = df.to_csv(index=False).encode("utf-8")
    blob_client.upload_blob(csv_data, overwrite=True)

    logger.info(f"Uploaded {len(df):,} rows to ADLS: {blob_path}")
    return blob_path


def run_ingest(source_filepath: str, output_filename: str) -> str:
    """
    Full ingestion flow: read source → upload to ADLS raw zone.

    Args:
        source_filepath: Local path to input CSV.
        output_filename: Blob filename for the uploaded file.

    Returns:
        ADLS blob path of the uploaded raw file.
    """
    df        = read_source_data(source_filepath)
    blob_path = upload_to_adls(df, output_filename)
    logger.info("Ingestion complete.")
    return blob_path


if __name__ == "__main__":
    run_ingest(
        source_filepath="data/sample/sample_input.csv",
        output_filename="ngo_operations_sample.csv"
    )
