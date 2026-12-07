"""
run_all_pipelines.py — One-Command Runner for All 3 E1 Ingestion Pipelines
--------------------------------------------------------------------------
Runs Patients, Lab Results, and Admissions pipelines sequentially using a shared
batch_id so all 3 files land cleanly in Azure ADLS Gen2 (or local storage if
DQ_LOCAL_STORAGE_ROOT is set).

Usage examples:
  1. Normal run (all 3 sources ~8% bad data):
       python -m src.ingestion.run_all_pipelines --batch-id batch_20261204_normal --scenario normal

  2. Full Demo Seed (uploads normal batch for all 3 + breach for lab_results + empty for admissions):
       python -m src.ingestion.run_all_pipelines --demo-seed
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone

from src.ingestion.admissions_pipeline import run_ingestion as run_admissions
from src.ingestion.lab_results_pipeline import run_ingestion as run_lab_results
from src.ingestion.patients_pipeline import run_ingestion as run_patients


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    parser = argparse.ArgumentParser(description="Run all 3 Healthcare Ingestion Pipelines (E1)")
    parser.add_argument("--batch-id", default=None, help="Shared batch_id across all 3 pipelines")
    parser.add_argument("--scenario", default="normal", choices=("normal", "breach", "empty"))
    parser.add_argument(
        "--demo-seed",
        action="store_true",
        help="Uploads ALL 3 demo batches to ADLS Gen2: normal_001 (all 3), breach_002 (labs), empty_003 (admissions)",
    )
    args = parser.parse_args()

    results = []
    if args.demo_seed:
        day_tag = datetime.now(timezone.utc).strftime("%Y%m%d")
        normal_batch = f"batch_{day_tag}_normal_001"
        breach_batch = f"batch_{day_tag}_breach_002"
        empty_batch = f"batch_{day_tag}_empty_003"

        results.append(run_patients(batch_id=normal_batch, scenario="normal", upload_raw=True))
        results.append(run_lab_results(batch_id=normal_batch, scenario="normal", upload_raw=True))
        results.append(run_admissions(batch_id=normal_batch, scenario="normal", upload_raw=True))
        results.append(run_lab_results(batch_id=breach_batch, scenario="breach", upload_raw=False))
        results.append(run_admissions(batch_id=empty_batch, scenario="empty", upload_raw=False))
    else:
        batch_id = args.batch_id or f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{args.scenario}"
        results.append(run_patients(batch_id=batch_id, scenario=args.scenario))
        results.append(run_lab_results(batch_id=batch_id, scenario=args.scenario))
        results.append(run_admissions(batch_id=batch_id, scenario=args.scenario))

    print("\n" + "=" * 72)
    print("E1 INGESTION RUN SUMMARY")
    print("=" * 72)
    for r in results:
        print(
            f"  [OK] {r['source_pipeline']:12s} | mode={r['scenario']:6s} | "
            f"batch={r['batch_id']} | staging_rows={r['staging_rows']:4d} -> {r['staging_uri']}"
        )
    print("=" * 72)


if __name__ == "__main__":
    main()
