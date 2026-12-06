"""Staging reader + storage backends (ADLS Gen2 / local folder)  [Owner: E2].

Reads  staging/{source}/batch_id={id}/data.csv  (contract #1 with E1).
Everything is read as text; typing/validation is the validators' job.
"""
from __future__ import annotations

import io
import os
from pathlib import Path

import pandas as pd

from .exceptions import StagingFileNotFoundError


class StorageBackend:
    def read_bytes(self, path: str) -> bytes:  # pragma: no cover - interface
        raise NotImplementedError

    def write_bytes(self, path: str, data: bytes) -> None:  # pragma: no cover
        raise NotImplementedError


class LocalStorage(StorageBackend):
    """Folder that mimics the ADLS container (used by tests / local demo)."""

    def __init__(self, root):
        self.root = Path(root)

    def _full(self, path: str) -> Path:
        full = (self.root / path).resolve()
        if self.root.resolve() not in full.parents and full != self.root.resolve():
            raise ValueError(f"Path escapes storage root: {path}")
        return full

    def read_bytes(self, path):
        full = self._full(path)
        if not full.exists():
            raise FileNotFoundError(path)
        return full.read_bytes()

    def write_bytes(self, path, data):
        full = self._full(path)
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_bytes(data)


class ADLSStorage(StorageBackend):
    """Azure Data Lake Storage Gen2 container (default: healthcare-datalake).

    Env vars (share the names with E1's .env):
      AZURE_STORAGE_CONNECTION_STRING   or
      AZURE_STORAGE_ACCOUNT_NAME + AZURE_STORAGE_ACCOUNT_KEY
      ADLS_CONTAINER  (default healthcare-datalake)
    """

    def __init__(self, container=None, connection_string=None, account_name=None, account_key=None):
        from azure.storage.filedatalake import DataLakeServiceClient  # lazy import

        container = container or os.getenv("ADLS_CONTAINER", "healthcare-datalake")
        connection_string = connection_string or os.getenv("AZURE_STORAGE_CONNECTION_STRING")
        if connection_string:
            service = DataLakeServiceClient.from_connection_string(connection_string)
        else:
            account_name = account_name or os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
            account_key = account_key or os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
            if not (account_name and account_key):
                raise RuntimeError("ADLS credentials missing (see ADLSStorage docstring)")
            service = DataLakeServiceClient(
                account_url=f"https://{account_name}.dfs.core.windows.net", credential=account_key
            )
        self._fs = service.get_file_system_client(container)

    def read_bytes(self, path):
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return self._fs.get_file_client(path).download_file().readall()
        except ResourceNotFoundError as exc:
            raise FileNotFoundError(path) from exc

    def write_bytes(self, path, data):
        self._fs.get_file_client(path).upload_data(data, overwrite=True)


def storage_from_env() -> StorageBackend:
    local = os.getenv("DQ_LOCAL_STORAGE_ROOT")
    if local:
        return LocalStorage(local)
    return ADLSStorage()


def read_staging(source_cfg: dict, source: str, batch_id: str, storage: StorageBackend) -> pd.DataFrame:
    path = source_cfg["staging_path"].format(source=source, batch_id=batch_id)
    try:
        data = storage.read_bytes(path)
    except FileNotFoundError as exc:
        raise StagingFileNotFoundError(f"Staging file not found: {path}") from exc

    if not data.strip():  # zero-byte file == empty batch (row-count rule will fail it)
        return pd.DataFrame(columns=list(source_cfg["columns"]))

    df = pd.read_csv(io.BytesIO(data), dtype=str)
    return clean_frame(df)


def clean_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Strip whitespace, turn blanks into None, return plain object columns."""
    out = pd.DataFrame(index=range(len(df)))
    for col in df.columns:
        s = df[col].astype(object)
        s = s.map(lambda v: v.strip() if isinstance(v, str) else v)
        s = s.map(lambda v: None if (v is None or pd.isna(v) or v == "") else v)
        out[col] = s.astype(object)
    return out
