"""
base_pipeline.py — Shared Ingestion Runner for the 3 Independent Source Pipelines
---------------------------------------------------------------------------------
Implements the exact E1 -> E2 -> E3 -> E4 contract:
  1. Reads clean original Synthea CSV from data/raw/{source_pipeline}.csv
  2. Uploads untouched clean copy to Azure ADLS Gen2 Raw Layer:
       raw/{source_pipeline}/dt=YYYY-MM-DD/{source_pipeline}.csv
  3. Runs fault_injector.inject_faults(mode=scenario, batch_id=batch_id) to create
     corrupted Staging data + mandatory Lineage Metadata (source_pipeline, batch_id, ingested_at)
  4. Uploads Staging CSV to the exact path E2's DQ Engine reads (Contract #1):
       staging/{source_pipeline}/batch_id={batch_id}/data.csv
  5. Calls E4's optional metrics hook (push_ingestion_metrics) if available
  6. Returns a clean summary dictionary for Airflow (E3) XCom / logging
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

from src.ingestion.adls_client import StorageClient, get_storage_client
from src.ingestion.fault_injector import inject_faults

logger = logging.getLogger("ingestion.pipeline")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"


def _push_ingestion_metrics_if_available(summary: Dict) -> None:
    """Best-effort hand-off to E4's observability library (never blocks ingestion)."""
    try:
        from src.observability.metrics import push_ingestion_metrics  # type: ignore
    except ImportError:
        logger.debug("src.observability.metrics not installed yet — skipping ingestion metrics push.")
        return
    try:
        push_ingestion_metrics(summary)
    except Exception:
        logger.exception("push_ingestion_metrics failed (non-fatal)")


def execute_source_pipeline(
    source_pipeline: str,
    batch_id: Optional[str] = None,
    scenario: str = "normal",
    seed: int = 42,
    raw_csv_path: Optional[str] = None,
    storage: Optional[StorageClient] = None,
    upload_raw: bool = True,
) -> Dict:
    """
    Core execution routine used by patients_pipeline, lab_results_pipeline,
    and admissions_pipeline.

    Guarantees that Prometheus metrics (`push_ingestion_metrics`) are pushed in
    BOTH success and failure cases (via `try / except / finally`), while still
    re-raising exceptions so Airflow triggers retries and failure callbacks.
    """
    t0 = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    dt_str = now_utc.strftime("%Y-%m-%d")
    batch_id = batch_id or f"batch_{now_utc.strftime('%Y%m%d_%H%M%S')}_{scenario}"

    raw_file = Path(raw_csv_path) if raw_csv_path else (DEFAULT_RAW_DIR / f"{source_pipeline}.csv")

    summary: Dict = {
        "source_pipeline": source_pipeline,
        "stage": "ingestion",
        "status": "FAILED",   # Flipped to SUCCESS only if all 4 steps complete
        "batch_id": batch_id,
        "scenario": scenario,
        "raw_rows": 0,
        "staging_rows": 0,
        "raw_path": f"raw/{source_pipeline}/dt={dt_str}/{source_pipeline}.csv",
        "raw_uri": None,
        "staging_path": f"staging/{source_pipeline}/batch_id={batch_id}/data.csv",
        "staging_uri": None,
        "fault_report": None,
        "error_type": None,
        "error_message": None,
        "duration_seconds": 0.0,
        "executed_at": None,
    }

    try:
        if not raw_file.exists():
            raise FileNotFoundError(
                f"Clean raw source file not found: {raw_file}. "
                "Make sure data/raw/{source_pipeline}.csv exists."
            )

        client = storage or get_storage_client()

        # Step 1: Read original clean Synthea dataset
        logger.info("[%s] Step 1/4: Reading clean raw data from %s", source_pipeline, raw_file)
        raw_df = pd.read_csv(raw_file)
        summary["raw_rows"] = len(raw_df)

        # Step 2: Preserve untouched clean data in ADLS Gen2 Raw Layer
        if upload_raw:
            logger.info(
                "[%s] Step 2/4: Uploading untouched clean copy to Raw Layer -> %s",
                source_pipeline,
                summary["raw_path"],
            )
            summary["raw_uri"] = client.upload_dataframe_csv(summary["raw_path"], raw_df)

        # Step 3: Inject controlled bad data + stamp Lineage Metadata
        logger.info("[%s] Step 3/4: Injecting faults (scenario=%s, batch_id=%s)", source_pipeline, scenario, batch_id)
        staging_df, fault_report = inject_faults(
            df=raw_df,
            source_pipeline=source_pipeline,
            mode=scenario,
            batch_id=batch_id,
            seed=seed,
        )
        summary["staging_rows"] = len(staging_df)
        summary["fault_report"] = fault_report

        # Step 4: Upload corrupted Staging batch to exact E1 -> E2 Contract #1 path
        logger.info("[%s] Step 4/4: Uploading Staging batch -> %s", source_pipeline, summary["staging_path"])
        summary["staging_uri"] = client.upload_dataframe_csv(summary["staging_path"], staging_df)

        summary["status"] = "SUCCESS"
        return summary

    except Exception as exc:
        summary["status"] = "FAILED"
        summary["error_type"] = type(exc).__name__
        summary["error_message"] = str(exc)
        logger.error(
            "[%s] Ingestion FAILED [%s]: %s",
            source_pipeline,
            summary["error_type"],
            summary["error_message"],
        )
        raise

    finally:
        summary["duration_seconds"] = round(time.perf_counter() - t0, 4)
        summary["executed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        _push_ingestion_metrics_if_available(summary)
        if summary["status"] == "SUCCESS":
            bad_est = (summary["fault_report"] or {}).get("estimated_bad_rate_pct", 0.0)
            logger.info(
                "[%s] Ingestion COMPLETE | batch=%s | raw=%d | staging=%d | bad_est=%.2f%% | %.3fs",
                source_pipeline,
                batch_id,
                summary["raw_rows"],
                summary["staging_rows"],
                bad_est,
                summary["duration_seconds"],
            )
