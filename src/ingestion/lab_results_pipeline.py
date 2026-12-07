"""
lab_results_pipeline.py — Source Pipeline #2: Lab Results Ingestion  [Owner: E1]
--------------------------------------------------------------------------------
Independent ingestion pipeline for Healthcare Lab Results data:
  1. Uploads untouched Synthea lab_results.csv -> ADLS Gen2 raw/lab_results/dt=YYYY-MM-DD/lab_results.csv
  2. Injects controlled faults (orphan patient_id, extreme medical values, bad types, nulls) + Metadata
  3. Uploads to ADLS Gen2 staging/lab_results/batch_id={batch_id}/data.csv

Airflow (E3) entrypoint:
    from src.ingestion.lab_results_pipeline import run_ingestion
    result = run_ingestion(batch_id="batch_20261204_001", scenario="normal")

CLI usage:
    python -m src.ingestion.lab_results_pipeline --batch-id batch_001 --scenario normal
"""

from __future__ import annotations

import argparse
import json
import logging
from typing import Dict, Optional

from src.ingestion.base_pipeline import execute_source_pipeline

SOURCE_NAME = "lab_results"


def run_ingestion(
    batch_id: Optional[str] = None,
    scenario: str = "normal",
    seed: int = 42,
    raw_csv_path: Optional[str] = None,
    upload_raw: bool = True,
) -> Dict:
    """Standard callable entrypoint used by Airflow (E3) and CLI."""
    return execute_source_pipeline(
        source_pipeline=SOURCE_NAME,
        batch_id=batch_id,
        scenario=scenario,
        seed=seed,
        raw_csv_path=raw_csv_path,
        upload_raw=upload_raw,
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    parser = argparse.ArgumentParser(description="Run Lab Results Ingestion Pipeline (ADLS Gen2)")
    parser.add_argument("--batch-id", default=None, help="Batch ID (auto-generated if omitted)")
    parser.add_argument("--scenario", default="normal", choices=("normal", "breach", "empty"))
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    result = run_ingestion(batch_id=args.batch_id, scenario=args.scenario, seed=args.seed)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
