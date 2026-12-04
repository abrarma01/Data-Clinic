"""Routing layer: Valid -> Curated | Invalid -> Quarantine (+ Audit)  [Owner: E2].

Targets
  * PostgreSQL (psycopg2 / any DB-API connection):
        curated.<table>              upsert by primary key  -> re-runs never duplicate rows
        quarantine.rejected_records  delete+insert per (source, batch_id) -> re-runs never duplicate
        audit.pipeline_runs          one row per run (history of retries is kept)
  * ADLS Gen2 (same storage backend the reader uses):
        curated/{source}/batch_id={id}/data.csv
        quarantine/{source}/batch_id={id}/rejected.csv

All SQL identifiers come from dq_rules.yaml and are validated before use;
all values are bound as parameters.
"""
from __future__ import annotations

import io
import json
import os
from datetime import datetime, timezone
from typing import Dict, Set, Tuple

import pandas as pd

from .config import check_identifier, split_table
from .reader import StorageBackend

QUARANTINE_TABLE = "quarantine.rejected_records"
AUDIT_TABLE = "audit.pipeline_runs"

QUARANTINE_COLUMNS = ["source_pipeline", "batch_id", "record_key", "row_number",
                      "failed_rule", "rejection_reason", "raw_payload", "detected_at"]
AUDIT_COLUMNS = ["run_id", "source_pipeline", "batch_id", "status", "error_type", "error_message",
                 "total_records", "valid_records", "rejected_records", "rejection_rate",
                 "max_rejection_rate", "duration_seconds", "errors_by_rule", "started_at", "finished_at"]

_SQL_TYPES = {"string": "TEXT", "int": "BIGINT", "float": "NUMERIC", "date": "DATE", "datetime": "TIMESTAMP"}


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f+00:00")


# ----------------------------------------------------------------------
# connection helpers
# ----------------------------------------------------------------------
def connect_from_env():
    """psycopg2 connection to postgres-dw.

    Supports DQ_PG_DSN, DW_POSTGRES_* (docker-compose standard), or POSTGRES_*.
    Inside docker-compose the host is `postgres-dw` and port is 5432
    (5433 is the host-published port for DBeaver / local tests).
    """
    import psycopg2  # lazy import

    dsn = os.getenv("DQ_PG_DSN")
    if dsn:
        return psycopg2.connect(dsn)
    return psycopg2.connect(
        host=os.getenv("DW_POSTGRES_HOST") or os.getenv("POSTGRES_HOST", "postgres-dw"),
        port=int(os.getenv("DW_POSTGRES_PORT") or os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("DW_POSTGRES_DB") or os.getenv("POSTGRES_DB", "healthcare_dq"),
        user=os.getenv("DW_POSTGRES_USER") or os.getenv("POSTGRES_USER", "dq_user"),
        password=os.getenv("DW_POSTGRES_PASSWORD") or os.getenv("POSTGRES_PASSWORD", "dq_pass"),
    )


def _ph(conn) -> str:
    """DB-API placeholder: sqlite3 -> ?, psycopg2 -> %s."""
    return "?" if type(conn).__module__.startswith("sqlite3") else "%s"


# ----------------------------------------------------------------------
# DDL (only a safety net - sql/init_schemas.sql is the source of truth)
# ----------------------------------------------------------------------
def ensure_curated_table(conn, source_cfg: dict) -> None:
    """CREATE TABLE IF NOT EXISTS from YAML -> a brand-new source needs no SQL."""
    schema, table = split_table(source_cfg["curated_table"])
    cols = [f"{c} {_SQL_TYPES[spec['type']]}" for c, spec in source_cfg["columns"].items()]
    cols.append("loaded_at TIMESTAMP")
    pk = ", ".join(check_identifier(k) for k in source_cfg["primary_key"])
    ddl = f"CREATE TABLE IF NOT EXISTS {schema}.{table} ({', '.join(cols)}, PRIMARY KEY ({pk}))"
    cur = conn.cursor()
    cur.execute(ddl)
    conn.commit()


def ensure_all_tables(conn, rules: dict) -> None:
    for name, cfg in rules["sources"].items():
        ensure_curated_table(conn, {**cfg, "name": name})


# ----------------------------------------------------------------------
# reference data for referential-integrity checks
# ----------------------------------------------------------------------
def fetch_reference_keys(conn, source_cfg: dict) -> Dict[Tuple[str, str], Set[str]]:
    refs: Dict[Tuple[str, str], Set[str]] = {}
    for r in source_cfg.get("referential", []):
        schema, table = split_table(r["ref_table"])
        col = check_identifier(r["ref_column"])
        cur = conn.cursor()
        cur.execute(f"SELECT {col} FROM {schema}.{table}")
        refs[(r["ref_table"], r["ref_column"])] = {str(row[0]) for row in cur.fetchall() if row[0] is not None}
    return refs


# ----------------------------------------------------------------------
# writers (DB) - call inside ONE transaction, commit is done by the caller
# ----------------------------------------------------------------------
def load_curated(conn, source_cfg: dict, valid: pd.DataFrame, loaded_at: str) -> int:
    if valid.empty:
        return 0
    schema, table = split_table(source_cfg["curated_table"])
    cols = list(source_cfg["columns"]) + ["loaded_at"]
    pk = [check_identifier(k) for k in source_cfg["primary_key"]]
    ph = _ph(conn)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in pk)
    sql = (f"INSERT INTO {schema}.{table} ({', '.join(cols)}) VALUES ({', '.join([ph] * len(cols))}) "
           f"ON CONFLICT ({', '.join(pk)}) DO UPDATE SET {updates}")
    rows = [tuple(r) + (loaded_at,) for r in valid[list(source_cfg["columns"])].itertuples(index=False, name=None)]
    conn.cursor().executemany(sql, rows)
    return len(rows)


def write_quarantine(conn, source: str, batch_id: str, rejected: pd.DataFrame, detected_at: str) -> int:
    """Idempotent per (source, batch_id): previous rows of the same batch are replaced."""
    ph = _ph(conn)
    cur = conn.cursor()
    cur.execute(f"DELETE FROM {QUARANTINE_TABLE} WHERE source_pipeline = {ph} AND batch_id = {ph}",
                (source, batch_id))
    if rejected.empty:
        return 0
    sql = (f"INSERT INTO {QUARANTINE_TABLE} ({', '.join(QUARANTINE_COLUMNS)}) "
           f"VALUES ({', '.join([ph] * len(QUARANTINE_COLUMNS))})")
    rows = [
        (source, batch_id,
         None if pd.isna(r.record_key) else r.record_key,
         int(r.row_number), r.failed_rule, r.rejection_reason, r.raw_payload, detected_at)
        for r in rejected.itertuples(index=False)
    ]
    cur.executemany(sql, rows)
    return len(rows)


def write_audit(conn, result: dict) -> None:
    ph = _ph(conn)
    sql = (f"INSERT INTO {AUDIT_TABLE} ({', '.join(AUDIT_COLUMNS)}) "
           f"VALUES ({', '.join([ph] * len(AUDIT_COLUMNS))})")
    values = (
        result["run_id"], result["source_pipeline"], result["batch_id"], result["status"],
        result.get("error_type"), result.get("error_message"),
        int(result["total_records"]), int(result["valid_records"]), int(result["rejected_records"]),
        float(result["rejection_rate"]), result.get("max_rejection_rate"),
        result.get("duration_seconds"), json.dumps(result.get("errors_by_rule", {})),
        result["started_at"], result["finished_at"],
    )
    conn.cursor().execute(sql, values)


# ----------------------------------------------------------------------
# writers (ADLS / storage)
# ----------------------------------------------------------------------
def _csv_bytes(df: pd.DataFrame) -> bytes:
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    return buf.getvalue().encode("utf-8")


def write_curated_file(storage: StorageBackend, source_cfg: dict, source: str, batch_id: str, valid: pd.DataFrame) -> str:
    path = source_cfg["curated_path"].format(source=source, batch_id=batch_id)
    storage.write_bytes(path, _csv_bytes(valid))
    return path


def write_quarantine_file(storage: StorageBackend, source_cfg: dict, source: str, batch_id: str,
                          rejected: pd.DataFrame, detected_at: str) -> str:
    path = source_cfg["quarantine_path"].format(source=source, batch_id=batch_id)
    out = rejected.copy()
    out.insert(0, "batch_id", batch_id)
    out.insert(0, "source_pipeline", source)
    out["detected_at"] = detected_at
    storage.write_bytes(path, _csv_bytes(out))
    return path
