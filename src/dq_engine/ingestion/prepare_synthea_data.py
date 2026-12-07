"""
prepare_synthea_data.py — Engineer 1 (Cloud Storage & Ingestion)
----------------------------------------------------------------
Transforms the official MITRE Synthea CSV dataset (patients.csv, observations.csv,
encounters.csv) into 3 clean, 100%-valid healthcare CSV datasets ready for
Azure ADLS Gen2 Raw Layer:
  1. data/raw/patients.csv      (~1,000 rows)
  2. data/raw/lab_results.csv   (~3,000 rows, 100% valid FK -> patients.patient_id)
  3. data/raw/admissions.csv    (~1,500 rows, 100% valid FK -> patients.patient_id)
"""

import glob
import os
import sys
from datetime import datetime
import pandas as pd

# Target physiological ranges (aligned with config/schemas.json)
LAB_LOINC_MAP = {
    "2339-0": ("Glucose", "mg/dL", 40.0, 500.0),
    "2345-7": ("Glucose", "mg/dL", 40.0, 500.0),
    "718-7":  ("Hemoglobin", "g/dL", 5.0, 22.0),
    "8867-4": ("Heart rate", "/min", 30.0, 220.0),
    "8480-6": ("Systolic Blood Pressure", "mm[Hg]", 60.0, 250.0),
    "8462-4": ("Diastolic Blood Pressure", "mm[Hg]", 30.0, 150.0),
    "39156-5": ("Body Mass Index", "kg/m2", 10.0, 80.0),
    "2093-3": ("Total Cholesterol", "mg/dL", 70.0, 500.0),
    "38483-4": ("Creatinine", "mg/dL", 0.2, 15.0),
    "2160-0": ("Creatinine", "mg/dL", 0.2, 15.0),
}


def find_csv(synthea_dir: str, filename: str) -> str:
    matches = glob.glob(os.path.join(synthea_dir, "**", filename), recursive=True)
    if not matches:
        raise FileNotFoundError(f"Could not find {filename} inside {synthea_dir}")
    return matches[0]


def prepare_patients(synthea_dir: str, target_rows: int = 1000, seed: int = 42) -> pd.DataFrame:
    df = pd.read_csv(find_csv(synthea_dir, "patients.csv"))
    # Clean and standardize columns
    out = pd.DataFrame({
        "patient_id": df["Id"].astype(str).str.strip(),
        "birth_date": pd.to_datetime(df["BIRTHDATE"], errors="coerce"),
        "gender": df["GENDER"].astype(str).str.strip().str.upper(),
        "first_name": df["FIRST"].astype(str).str.strip(),
        "last_name": df["LAST"].astype(str).str.strip(),
        "city": df["CITY"].astype(str).str.strip(),
        "state": df["STATE"].astype(str).str.strip(),
        "healthcare_expenses": pd.to_numeric(df["HEALTHCARE_EXPENSES"], errors="coerce"),
    })

    # Compute realistic age relative to reference year (2026) and filter to valid range [0, 120]
    ref_date = pd.Timestamp("2026-01-01")
    out["age"] = ((ref_date - out["birth_date"]).dt.days // 365).astype("Int64")

    # Enforce 100% clean baseline rules
    out = out.dropna(subset=[
        "patient_id", "birth_date", "age", "gender",
        "first_name", "last_name", "city", "state", "healthcare_expenses"
    ])
    out = out[out["gender"].isin(["M", "F"])]
    out = out[(out["age"] >= 0) & (out["age"] <= 120)]
    out = out[(out["healthcare_expenses"] >= 0.0) & (out["healthcare_expenses"] <= 5_000_000.0)]
    out = out.drop_duplicates(subset=["patient_id"])

    if len(out) > target_rows:
        out = out.sample(n=target_rows, random_state=seed)

    out["birth_date"] = out["birth_date"].dt.strftime("%Y-%m-%d")
    out["age"] = out["age"].astype(int)
    out["healthcare_expenses"] = out["healthcare_expenses"].round(2)

    cols = [
        "patient_id", "birth_date", "age", "gender",
        "first_name", "last_name", "city", "state", "healthcare_expenses"
    ]
    return out[cols].reset_index(drop=True)


def prepare_lab_results(
    synthea_dir: str,
    valid_patient_ids: set,
    target_rows: int = 3000,
    seed: int = 42,
) -> pd.DataFrame:
    df = pd.read_csv(
        find_csv(synthea_dir, "observations.csv"),
        usecols=["DATE", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION", "VALUE", "UNITS", "TYPE"],
        low_memory=False,
    )

    df["PATIENT"] = df["PATIENT"].astype(str).str.strip()
    df["CODE"] = df["CODE"].astype(str).str.strip()

    # Keep only numeric lab measurements for our valid patients & mapped LOINC codes
    df = df[
        (df["PATIENT"].isin(valid_patient_ids))
        & (df["CODE"].isin(LAB_LOINC_MAP.keys()))
    ].copy()

    df["test_date"] = pd.to_datetime(df["DATE"], errors="coerce", utc=True).dt.tz_localize(None)
    df["result_value"] = pd.to_numeric(df["VALUE"], errors="coerce")
    df["encounter_id"] = df["ENCOUNTER"].fillna("ENC-UNKNOWN").astype(str).str.strip()

    df["test_name"] = df["CODE"].map(lambda c: LAB_LOINC_MAP[c][0])
    df["units"] = df["CODE"].map(lambda c: LAB_LOINC_MAP[c][1])
    df["_min"] = df["CODE"].map(lambda c: LAB_LOINC_MAP[c][2])
    df["_max"] = df["CODE"].map(lambda c: LAB_LOINC_MAP[c][3])

    df = df.dropna(subset=["PATIENT", "encounter_id", "test_date", "result_value", "test_name", "units"])
    df = df[(df["result_value"] >= df["_min"]) & (df["result_value"] <= df["_max"])]

    if len(df) > target_rows:
        df = df.sample(n=target_rows, random_state=seed)

    df = df.reset_index(drop=True)
    out = pd.DataFrame({
        "lab_id": [f"LAB-{i + 1:06d}" for i in range(len(df))],
        "patient_id": df["PATIENT"],
        "encounter_id": df["encounter_id"],
        "test_date": df["test_date"].dt.strftime("%Y-%m-%d"),
        "loinc_code": df["CODE"],
        "test_name": df["test_name"],
        "result_value": df["result_value"].round(2),
        "units": df["units"],
    })
    return out


def prepare_admissions(
    synthea_dir: str,
    valid_patient_ids: set,
    target_rows: int = 1500,
    seed: int = 42,
) -> pd.DataFrame:
    df = pd.read_csv(
        find_csv(synthea_dir, "encounters.csv"),
        usecols=["Id", "START", "STOP", "PATIENT", "ENCOUNTERCLASS", "DESCRIPTION", "TOTAL_CLAIM_COST"],
        low_memory=False,
    )

    df["PATIENT"] = df["PATIENT"].astype(str).str.strip()
    df = df[df["PATIENT"].isin(valid_patient_ids)].copy()

    adm_dt = pd.to_datetime(df["START"], errors="coerce", utc=True).dt.tz_localize(None)
    dis_dt = pd.to_datetime(df["STOP"], errors="coerce", utc=True).dt.tz_localize(None)

    out = pd.DataFrame({
        "admission_id": df["Id"].astype(str).str.strip(),
        "patient_id": df["PATIENT"],
        "admission_date": adm_dt,
        "discharge_date": dis_dt,
        "encounter_class": df["ENCOUNTERCLASS"].astype(str).str.strip().str.lower(),
        "department_description": df["DESCRIPTION"].astype(str).str.strip(),
        "total_claim_cost": pd.to_numeric(df["TOTAL_CLAIM_COST"], errors="coerce"),
    })

    out = out.dropna()
    out = out.drop_duplicates(subset=["admission_id"])
    # Enforce logical date order and valid cost range
    out = out[out["discharge_date"] >= out["admission_date"]]
    out = out[(out["total_claim_cost"] >= 0.0) & (out["total_claim_cost"] <= 1_000_000.0)]

    if len(out) > target_rows:
        out = out.sample(n=target_rows, random_state=seed)

    out["admission_date"] = out["admission_date"].dt.strftime("%Y-%m-%d %H:%M:%S")
    out["discharge_date"] = out["discharge_date"].dt.strftime("%Y-%m-%d %H:%M:%S")
    out["total_claim_cost"] = out["total_claim_cost"].round(2)
    return out.reset_index(drop=True)


def run_preparation(synthea_dir: str, output_raw_dir: str) -> dict:
    os.makedirs(output_raw_dir, exist_ok=True)

    patients_df = prepare_patients(synthea_dir, target_rows=1000)
    valid_pids = set(patients_df["patient_id"])

    labs_df = prepare_lab_results(synthea_dir, valid_pids, target_rows=3000)
    admissions_df = prepare_admissions(synthea_dir, valid_pids, target_rows=1500)

    patients_path = os.path.join(output_raw_dir, "patients.csv")
    labs_path = os.path.join(output_raw_dir, "lab_results.csv")
    admissions_path = os.path.join(output_raw_dir, "admissions.csv")

    patients_df.to_csv(patients_path, index=False)
    labs_df.to_csv(labs_path, index=False)
    admissions_df.to_csv(admissions_path, index=False)

    summary = {
        "patients": {"rows": len(patients_df), "path": patients_path, "nulls": int(patients_df.isna().sum().sum())},
        "lab_results": {"rows": len(labs_df), "path": labs_path, "nulls": int(labs_df.isna().sum().sum())},
        "admissions": {"rows": len(admissions_df), "path": admissions_path, "nulls": int(admissions_df.isna().sum().sum())},
    }
    return summary


if __name__ == "__main__":
    synthea_src = sys.argv[1]
    out_dir = sys.argv[2]
    res = run_preparation(synthea_src, out_dir)
    print("Clean Synthea Raw Datasets Created Successfully:")
    for name, info in res.items():
        print(f"  - {name:12s}: {info['rows']:5d} clean rows | nulls={info['nulls']} | {info['path']}")
