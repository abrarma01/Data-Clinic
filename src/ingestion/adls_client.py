"""
adls_client.py — Engineer 1 (Azure Data Lake Storage Gen2 Client)
-----------------------------------------------------------------
Handles uploading & reading files in Azure Data Lake Storage Gen2 (ADLS Gen2),
with an automatic Local Folder fallback for offline testing (when
DQ_LOCAL_STORAGE_ROOT is set).

Environment variables (100% aligned with Engineer 2's src/dq_engine/reader.py):
  - AZURE_STORAGE_CONNECTION_STRING   (Recommended — from Azure Portal -> Access keys)
    OR:
  - AZURE_STORAGE_ACCOUNT_NAME + AZURE_STORAGE_ACCOUNT_KEY
  - ADLS_CONTAINER                    (Default: healthcare-datalake)
  - DQ_LOCAL_STORAGE_ROOT             (Optional: local folder path for dry-run tests)
"""

from __future__ import annotations

import io
import logging
import os
from pathlib import Path
from typing import Optional

import pandas as pd
from dotenv import load_dotenv

# Load variables from project .env automatically (if present)
load_dotenv()

logger = logging.getLogger("ingestion.adls_client")


class StorageClient:
    """Common interface implemented by both ADLSGen2Client and LocalStorageClient."""

    def upload_bytes(self, remote_path: str, data: bytes) -> str:
        raise NotImplementedError

    def upload_dataframe_csv(self, remote_path: str, df: pd.DataFrame) -> str:
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        return self.upload_bytes(remote_path, buf.getvalue().encode("utf-8"))

    def file_exists(self, remote_path: str) -> bool:
        raise NotImplementedError


class LocalStorageClient(StorageClient):
    """Mirrors ADLS Gen2 folder layout on local disk for offline testing."""

    def __init__(self, root_dir: str):
        self.root = Path(root_dir).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def upload_bytes(self, remote_path: str, data: bytes) -> str:
        target = (self.root / remote_path).resolve()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        logger.info("[LOCAL] Saved %d bytes -> %s", len(data), target)
        return str(target)

    def file_exists(self, remote_path: str) -> bool:
        return (self.root / remote_path).exists()


class ADLSGen2Client(StorageClient):
    """Production client for Azure Data Lake Storage Gen2 (Hierarchical Namespace)."""

    def __init__(
        self,
        container: Optional[str] = None,
        connection_string: Optional[str] = None,
        account_name: Optional[str] = None,
        account_key: Optional[str] = None,
    ):
        from azure.storage.filedatalake import DataLakeServiceClient

        self.container = container or os.getenv("ADLS_CONTAINER", "healthcare-datalake")
        conn_str = connection_string or os.getenv("AZURE_STORAGE_CONNECTION_STRING")

        if conn_str:
            self._service = DataLakeServiceClient.from_connection_string(conn_str)
        else:
            acc_name = account_name or os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
            acc_key = account_key or os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
            if not (acc_name and acc_key):
                raise RuntimeError(
                    "Azure ADLS Gen2 credentials missing! Set AZURE_STORAGE_CONNECTION_STRING "
                    "(or AZURE_STORAGE_ACCOUNT_NAME + AZURE_STORAGE_ACCOUNT_KEY) in your .env file, "
                    "or set DQ_LOCAL_STORAGE_ROOT for offline local testing."
                )
            self._service = DataLakeServiceClient(
                account_url=f"https://{acc_name}.dfs.core.windows.net",
                credential=acc_key,
            )

        self._fs = self._service.get_file_system_client(self.container)
        # Ensure container exists (safe idempotent check)
        if not self._fs.exists():
            logger.info("[ADLS] Container '%s' not found — creating it...", self.container)
            self._fs.create_file_system()

    def upload_bytes(self, remote_path: str, data: bytes) -> str:
        # Ensure parent directory path exists in ADLS Gen2 hierarchical namespace
        parent_dir = os.path.dirname(remote_path).replace("\\", "/")
        if parent_dir:
            dir_client = self._fs.get_directory_client(parent_dir)
            dir_client.create_directory()

        file_client = self._fs.get_file_client(remote_path)
        file_client.upload_data(data, overwrite=True)
        full_uri = f"abfss://{self.container}/{remote_path}"
        logger.info("[ADLS Gen2] Uploaded %d bytes -> %s", len(data), full_uri)
        return full_uri

    def file_exists(self, remote_path: str) -> bool:
        return self._fs.get_file_client(remote_path).exists()


def get_storage_client(local_root: Optional[str] = None) -> StorageClient:
    """
    Factory returning LocalStorageClient if DQ_LOCAL_STORAGE_ROOT (or local_root) is set,
    otherwise connects to live Azure ADLS Gen2 using .env credentials.
    """
    local_dir = local_root or os.getenv("DQ_LOCAL_STORAGE_ROOT")
    if local_dir:
        return LocalStorageClient(local_dir)
    return ADLSGen2Client()
