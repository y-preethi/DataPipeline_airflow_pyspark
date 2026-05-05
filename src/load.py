"""
load.py
-------
Stage 4: Load transformed Parquet files from local output into
Azure Data Lake Storage (processed zone), partitioned by date.
"""

import os
import logging
from pathlib import Path
from azure.storage.blob import BlobServiceClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

AZURE_ACCOUNT_NAME = os.getenv("AZURE_STORAGE_ACCOUNT_NAME", "your_account_name")
AZURE_ACCOUNT_KEY  = os.getenv("AZURE_STORAGE_ACCOUNT_KEY", "your_account_key")
CONTAINER_NAME     = os.getenv("AZURE_CONTAINER_NAME", "datalake")
PROCESSED_ZONE     = "processed/ngo_operations"


def get_blob_client() -> BlobServiceClient:
    conn_str = (
        f"DefaultEndpointsProtocol=https;"
        f"AccountName={AZURE_ACCOUNT_NAME};"
        f"AccountKey={AZURE_ACCOUNT_KEY};"
        f"EndpointSuffix=core.windows.net"
    )
    return BlobServiceClient.from_connection_string(conn_str)


def upload_parquet_directory(local_dir: str, adls_prefix: str) -> int:
    """
    Recursively upload all Parquet files from a local directory to ADLS.

    Args:
        local_dir:   Local directory containing Parquet files.
        adls_prefix: ADLS path prefix (e.g. 'processed/ngo_operations/detail').

    Returns:
        Number of files uploaded.
    """
    client    = get_blob_client()
    container = client.get_container_client(CONTAINER_NAME)
    uploaded  = 0

    for filepath in Path(local_dir).rglob("*.parquet"):
        # Preserve partition folder structure in ADLS
        relative_path = filepath.relative_to(local_dir)
        blob_path     = f"{adls_prefix}/{relative_path}"

        with open(filepath, "rb") as f:
            container.get_blob_client(blob_path).upload_blob(f, overwrite=True)

        logger.info(f"Uploaded: {blob_path}")
        uploaded += 1

    return uploaded


def run_load(local_output_dir: str = "output/transformed") -> None:
    """
    Load all Parquet output from transform stage into ADLS processed zone.

    Args:
        local_output_dir: Local path where transform.py wrote Parquet files.
    """
    logger.info(f"Starting load from: {local_output_dir}")

    detail_count = upload_parquet_directory(
        local_dir=f"{local_output_dir}/detail",
        adls_prefix=f"{PROCESSED_ZONE}/detail"
    )
    summary_count = upload_parquet_directory(
        local_dir=f"{local_output_dir}/summary",
        adls_prefix=f"{PROCESSED_ZONE}/summary"
    )

    total = detail_count + summary_count
    logger.info(f"Load complete. {total} files uploaded to ADLS processed zone.")


if __name__ == "__main__":
    run_load()
