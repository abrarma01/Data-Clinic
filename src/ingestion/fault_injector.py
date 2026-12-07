"""
fault_injector.py — Engineer 1 (Cloud Storage & Source Ingestion Pipelines)
---------------------------------------------------------------------------
Controlled Bad-Data Injection Engine for Healthcare Pipelines:
  - patients
  - lab_results
  - admissions

Supported modes:
  1. "normal" : Injects ~8% realistic bad records (within 6%–10% target) so
                valid records flow to Curated and bad records go to Quarantine.
  2. "breach" : Injects ~30% bad records (>25% target) to exceed the 15% DQ
                threshold gate, fail the batch, trigger Airflow retries & Alerts.
  3. "empty"  : Returns a 0-row DataFrame (with valid headers + metadata) to
                test Row-Count / Empty-Batch critical failure & Alerting.

Also stamps mandatory Staging Lineage Metadata columns:
  - source_pipeline
  - batch_id
  - ingested_at (UTC ISO-8601)
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from typing import Dict, Tuple

import numpy as np
import pandas as pd

SUPPORTED_SOURCES = ("patients", "lab_results", "admissions")
SUPPORTED_MODES = ("normal", "breach", "empty")


def _stamp_metadata(df: pd.DataFrame, source_pipeline: str, batch_id: str) -> pd.DataFrame:
    """Attach mandatory lineage metadata columns required by Engineer 2's DQ Engine."""
    out = df.copy()
    out["source_pipeline"] = source_pipeline
    out["batch_id"] = batch_id
    out["ingested_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return out


def _pick_disjoint_slices(n_rows: int, counts: Dict[str, int], rng: np.random.Generator) -> Dict[str, np.ndarray]:
    """Select non-overlapping row indices for each fault category."""
    total_needed = min(sum(counts.values()), n_rows)
    chosen = rng.choice(n_rows, size=total_needed, replace=False)
    slices: Dict[str, np.ndarray] = {}
    cursor = 0
    for key, cnt in counts.items():
        take = min(cnt, max(0, total_needed - cursor))
        slices[key] = chosen[cursor : cursor + take]
        cursor += take
    return slices


def inject_patients_faults(
    df: pd.DataFrame,
    mode: str = "normal",
    batch_id: str = "batch_001",
    seed: int = 42,
) -> Tuple[pd.DataFrame, Dict]:
    """
    Inject realistic faults into Patients dataset:
      - Null values in patient_id, birth_date, gender
      - Invalid date formats in birth_date (schema/type check)
      - Out-of-range age (<0 or >120)
      - Duplicate patient_id rows
    """
    if mode == "empty":
        empty_df = _stamp_metadata(df.iloc[0:0].copy(), "patients", batch_id)
        return empty_df, {
            "source_pipeline": "patients",
            "mode": "empty",
            "batch_id": batch_id,
            "original_rows": len(df),
            "output_rows": 0,
            "injected_faults": {"empty_batch": True},
            "estimated_bad_rate_pct": 100.0,
        }

    rng = np.random.default_rng(seed)
    out = df.copy()
    n = len(out)
    target_rate = 0.08 if mode == "normal" else 0.30

    # Distribute faults across 4 distinct check types
    n_null_pid = max(1, int(n * target_rate * 0.25))
    n_null_gender_dob = max(1, int(n * target_rate * 0.20))
    n_bad_date = max(1, int(n * target_rate * 0.20))
    n_bad_age = max(1, int(n * target_rate * 0.20))
    n_dups = max(1, int(n * target_rate * 0.15))

    slices = _pick_disjoint_slices(
        n,
        {
            "null_patient_id": n_null_pid,
            "null_gender_dob": n_null_gender_dob,
            "invalid_birth_date": n_bad_date,
            "out_of_range_age": n_bad_age,
        },
        rng,
    )

    # 1. Null primary keys & required fields
    out.loc[slices["null_patient_id"], "patient_id"] = np.nan
    half = len(slices["null_gender_dob"]) // 2
    out.loc[slices["null_gender_dob"][:half], "gender"] = np.nan
    out.loc[slices["null_gender_dob"][half:], "birth_date"] = np.nan

    # 2. Invalid date formats (Schema / Type validation)
    out["birth_date"] = out["birth_date"].astype("object")
    bad_dates = ["32-13-1990", "not-a-date", "1999/99/99", "0000-00-00"]
    out.loc[slices["invalid_birth_date"], "birth_date"] = rng.choice(
        bad_dates, size=len(slices["invalid_birth_date"])
    )

    # 3. Out-of-range age (< 0 or > 120)
    bad_ages = rng.choice([-12, -3, 135, 160, 210], size=len(slices["out_of_range_age"]))
    out.loc[slices["out_of_range_age"], "age"] = bad_ages

    # 4. Duplicate patient_id records (appended copies of clean rows)
    clean_mask = ~out.index.isin(np.concatenate(list(slices.values())))
    clean_candidates = out[clean_mask]
    dup_rows = clean_candidates.sample(n=min(n_dups, len(clean_candidates)), random_state=seed).copy()
    out = pd.concat([out, dup_rows], ignore_index=True)

    out = _stamp_metadata(out, "patients", batch_id)
    total_bad = (
        len(slices["null_patient_id"])
        + len(slices["null_gender_dob"])
        + len(slices["invalid_birth_date"])
        + len(slices["out_of_range_age"])
        + len(dup_rows)
    )
    summary = {
        "source_pipeline": "patients",
        "mode": mode,
        "batch_id": batch_id,
        "original_rows": n,
        "output_rows": len(out),
        "injected_faults": {
            "null_patient_id": len(slices["null_patient_id"]),
            "null_gender_or_birth_date": len(slices["null_gender_dob"]),
            "invalid_birth_date_format": len(slices["invalid_birth_date"]),
            "out_of_range_age": len(slices["out_of_range_age"]),
            "duplicate_patient_rows": len(dup_rows),
        },
        "total_corrupted_rows": total_bad,
        "estimated_bad_rate_pct": round((total_bad / len(out)) * 100, 2),
    }
    return out, summary


def inject_lab_results_faults(
    df: pd.DataFrame,
    mode: str = "normal",
    batch_id: str = "batch_001",
    seed: int = 42,
) -> Tuple[pd.DataFrame, Dict]:
    """
    Inject realistic faults into Lab Results dataset:
      - Referential integrity violations (fake/orphan patient_id not in Patients)
      - Out-of-range medical values (e.g., Glucose -50 / 1500, Hemoglobin 45)
      - Wrong data types (non-numeric strings in result_value)
      - Null values in result_value or test_name
    """
    if mode == "empty":
        empty_df = _stamp_metadata(df.iloc[0:0].copy(), "lab_results", batch_id)
        return empty_df, {
            "source_pipeline": "lab_results",
            "mode": "empty",
            "batch_id": batch_id,
            "original_rows": len(df),
            "output_rows": 0,
            "injected_faults": {"empty_batch": True},
            "estimated_bad_rate_pct": 100.0,
        }

    rng = np.random.default_rng(seed + 10)
    out = df.copy()
    n = len(out)
    target_rate = 0.08 if mode == "normal" else 0.30

    n_orphan_fk = max(1, int(n * target_rate * 0.35))
    n_out_of_range = max(1, int(n * target_rate * 0.30))
    n_bad_type = max(1, int(n * target_rate * 0.20))
    n_nulls = max(1, int(n * target_rate * 0.15))

    slices = _pick_disjoint_slices(
        n,
        {
            "orphan_patient_id": n_orphan_fk,
            "out_of_range_value": n_out_of_range,
            "invalid_numeric_type": n_bad_type,
            "null_required_field": n_nulls,
        },
        rng,
    )

    # 1. Referential integrity violations (non-existent patient_id)
    fake_pids = [f"ORPHAN-PAT-{900000 + i}" for i in range(len(slices["orphan_patient_id"]))]
    out.loc[slices["orphan_patient_id"], "patient_id"] = fake_pids

    # Convert result_value to object so we can inject both extreme floats & strings
    out["result_value"] = out["result_value"].astype("object")

    # 2. Out-of-range medical values
    extreme_vals = rng.choice([-50.0, -12.5, 999.9, 1500.0, 2400.0], size=len(slices["out_of_range_value"]))
    out.loc[slices["out_of_range_value"], "result_value"] = extreme_vals

    # 3. Wrong data type (strings in numeric column)
    bad_strings = rng.choice(["N/A", "INVALID", "ERR_LAB", "pending"], size=len(slices["invalid_numeric_type"]))
    out.loc[slices["invalid_numeric_type"], "result_value"] = bad_strings

    # 4. Null values
    half = len(slices["null_required_field"]) // 2
    out.loc[slices["null_required_field"][:half], "result_value"] = np.nan
    out.loc[slices["null_required_field"][half:], "test_name"] = np.nan

    out = _stamp_metadata(out, "lab_results", batch_id)
    total_bad = sum(len(v) for v in slices.values())
    summary = {
        "source_pipeline": "lab_results",
        "mode": mode,
        "batch_id": batch_id,
        "original_rows": n,
        "output_rows": len(out),
        "injected_faults": {
            "referential_integrity_orphan_patient_id": len(slices["orphan_patient_id"]),
            "out_of_range_medical_values": len(slices["out_of_range_value"]),
            "invalid_type_in_result_value": len(slices["invalid_numeric_type"]),
            "null_result_or_test_name": len(slices["null_required_field"]),
        },
        "total_corrupted_rows": total_bad,
        "estimated_bad_rate_pct": round((total_bad / len(out)) * 100, 2),
    }
    return out, summary


def inject_admissions_faults(
    df: pd.DataFrame,
    mode: str = "normal",
    batch_id: str = "batch_001",
    seed: int = 42,
) -> Tuple[pd.DataFrame, Dict]:
    """
    Inject realistic faults into Admissions dataset:
      - Referential integrity violations (orphan patient_id)
      - Cross-column date logic violation (discharge_date < admission_date)
      - Negative total_claim_cost (range violation)
      - Duplicate admission_id rows
      - Empty batch mode (0 rows -> Row-count validation failure)
    """
    if mode == "empty":
        empty_df = _stamp_metadata(df.iloc[0:0].copy(), "admissions", batch_id)
        return empty_df, {
            "source_pipeline": "admissions",
            "mode": "empty",
            "batch_id": batch_id,
            "original_rows": len(df),
            "output_rows": 0,
            "injected_faults": {"empty_batch_zero_rows": True},
            "estimated_bad_rate_pct": 100.0,
        }

    rng = np.random.default_rng(seed + 20)
    out = df.copy()
    n = len(out)
    target_rate = 0.08 if mode == "normal" else 0.30

    n_orphan_fk = max(1, int(n * target_rate * 0.30))
    n_bad_date_logic = max(1, int(n * target_rate * 0.30))
    n_neg_cost = max(1, int(n * target_rate * 0.20))
    n_dups = max(1, int(n * target_rate * 0.20))

    slices = _pick_disjoint_slices(
        n,
        {
            "orphan_patient_id": n_orphan_fk,
            "discharge_before_admission": n_bad_date_logic,
            "negative_claim_cost": n_neg_cost,
        },
        rng,
    )

    # 1. Referential integrity violations
    fake_pids = [f"ORPHAN-ADM-{800000 + i}" for i in range(len(slices["orphan_patient_id"]))]
    out.loc[slices["orphan_patient_id"], "patient_id"] = fake_pids

    # 2. Logical date error: set discharge_date 5 days BEFORE admission_date
    adm_ts = pd.to_datetime(out.loc[slices["discharge_before_admission"], "admission_date"])
    bad_dis_ts = (adm_ts - pd.Timedelta(days=5)).dt.strftime("%Y-%m-%d %H:%M:%S")
    out.loc[slices["discharge_before_admission"], "discharge_date"] = bad_dis_ts

    # 3. Negative claim cost (range violation)
    out.loc[slices["negative_claim_cost"], "total_claim_cost"] = rng.choice(
        [-250.0, -1200.5, -99.99], size=len(slices["negative_claim_cost"])
    )

    # 4. Duplicate admission_id records
    clean_mask = ~out.index.isin(np.concatenate(list(slices.values())))
    clean_candidates = out[clean_mask]
    dup_rows = clean_candidates.sample(n=min(n_dups, len(clean_candidates)), random_state=seed + 20).copy()
    out = pd.concat([out, dup_rows], ignore_index=True)

    out = _stamp_metadata(out, "admissions", batch_id)
    total_bad = (
        len(slices["orphan_patient_id"])
        + len(slices["discharge_before_admission"])
        + len(slices["negative_claim_cost"])
        + len(dup_rows)
    )
    summary = {
        "source_pipeline": "admissions",
        "mode": mode,
        "batch_id": batch_id,
        "original_rows": n,
        "output_rows": len(out),
        "injected_faults": {
            "referential_integrity_orphan_patient_id": len(slices["orphan_patient_id"]),
            "discharge_before_admission_date": len(slices["discharge_before_admission"]),
            "negative_total_claim_cost": len(slices["negative_claim_cost"]),
            "duplicate_admission_rows": len(dup_rows),
        },
        "total_corrupted_rows": total_bad,
        "estimated_bad_rate_pct": round((total_bad / len(out)) * 100, 2),
    }
    return out, summary


def inject_faults(
    df: pd.DataFrame,
    source_pipeline: str,
    mode: str = "normal",
    batch_id: str | None = None,
    seed: int = 42,
) -> Tuple[pd.DataFrame, Dict]:
    """
    Unified entrypoint used by Engineer 1's 3 Ingestion Pipelines and CLI.

    Args:
        df: Clean source DataFrame (from Raw Layer).
        source_pipeline: One of 'patients', 'lab_results', 'admissions'.
        mode: One of 'normal' (6-10% errors), 'breach' (>25% errors), 'empty' (0 rows).
        batch_id: Unique batch identifier (auto-generated if omitted).
        seed: Random seed for reproducible testing.

    Returns:
        (staging_df_with_metadata, injection_summary_dict)
    """
    if source_pipeline not in SUPPORTED_SOURCES:
        raise ValueError(f"Unsupported source_pipeline='{source_pipeline}'. Must be one of {SUPPORTED_SOURCES}")
    if mode not in SUPPORTED_MODES:
        raise ValueError(f"Unsupported mode='{mode}'. Must be one of {SUPPORTED_MODES}")

    if not batch_id:
        batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{mode}"

    dispatch = {
        "patients": inject_patients_faults,
        "lab_results": inject_lab_results_faults,
        "admissions": inject_admissions_faults,
    }
    return dispatch[source_pipeline](df=df, mode=mode, batch_id=batch_id, seed=seed)


def main() -> None:
    parser = argparse.ArgumentParser(description="Healthcare Bad-Data Fault Injector (Engineer 1)")
    parser.add_argument("--source", required=True, choices=SUPPORTED_SOURCES, help="Target dataset")
    parser.add_argument("--mode", default="normal", choices=SUPPORTED_MODES, help="Injection mode")
    parser.add_argument("--input", required=True, help="Path to clean raw CSV file")
    parser.add_argument("--output", required=True, help="Path to write corrupted staging CSV file")
    parser.add_argument("--batch-id", default=None, help="Optional batch_id metadata value")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()

    raw_df = pd.read_csv(args.input)
    staging_df, report = inject_faults(
        df=raw_df,
        source_pipeline=args.source,
        mode=args.mode,
        batch_id=args.batch_id,
        seed=args.seed,
    )

    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    staging_df.to_csv(args.output, index=False)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
