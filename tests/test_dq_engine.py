"""Tests for the Centralized DQ Engine  [Owner: E2].

Layers
  * unit tests      - one test per check, on tiny hand-made frames
  * integration     - run_dq_pipeline() on the REAL sample batches (tests/fixtures/staging),
                      against an in-memory DB-API database (sqlite with curated/quarantine/audit
                      attached as schemas) and a local folder that mimics the ADLS container
  * postgres        - the same flow on a real PostgreSQL after executing sql/init_schemas.sql
                      (runs only when DQ_TEST_PG_DSN is set - CI sets it)
"""
import json
import os
import re
import shutil
import sqlite3
from pathlib import Path

import pandas as pd
import pytest
import yaml

from src.dq_engine import (DataQualityThresholdExceededError, EmptyBatchError, SchemaMismatchError,
                           StagingFileNotFoundError, run_dq_pipeline)
from src.dq_engine import router
from src.dq_engine.config import ConfigError, get_source_config, load_rules
from src.dq_engine.reader import LocalStorage, clean_frame
from src.dq_engine.validators import (check_columns, check_row_count, parse_series, validate_dataframe)

ROOT = Path(__file__).resolve().parents[1]
RULES_PATH = ROOT / "config" / "dq_rules.yaml"
FIXTURES = Path(__file__).parent / "fixtures"
NORMAL = "batch_20261126_normal_001"
BREACH = "batch_20261126_breach_002"
EMPTY = "batch_20261126_empty_003"
SEED = "seed_clean_000"

META = {"source_pipeline": "x", "batch_id": "b1", "ingested_at": "2026-11-25T22:39:05Z"}


# ----------------------------------------------------------------------
# fixtures / helpers
# ----------------------------------------------------------------------
@pytest.fixture
def rules():
    return load_rules(RULES_PATH)


@pytest.fixture
def storage(tmp_path):
    shutil.copytree(FIXTURES / "staging", tmp_path / "staging")
    return LocalStorage(tmp_path)


def _make_db():
    conn = sqlite3.connect(":memory:")
    for schema in ("curated", "quarantine", "audit"):
        conn.execute(f"ATTACH DATABASE ':memory:' AS {schema}")
    conn.execute("""CREATE TABLE quarantine.rejected_records (
        id INTEGER PRIMARY KEY AUTOINCREMENT, source_pipeline TEXT NOT NULL, batch_id TEXT NOT NULL,
        record_key TEXT, row_number INTEGER, failed_rule TEXT NOT NULL, rejection_reason TEXT NOT NULL,
        raw_payload TEXT NOT NULL, detected_at TEXT NOT NULL)""")
    conn.execute("""CREATE TABLE audit.pipeline_runs (
        run_id TEXT PRIMARY KEY, source_pipeline TEXT, batch_id TEXT, status TEXT, error_type TEXT,
        error_message TEXT, total_records INTEGER, valid_records INTEGER, rejected_records INTEGER,
        rejection_rate REAL, max_rejection_rate REAL, duration_seconds REAL, errors_by_rule TEXT,
        started_at TEXT, finished_at TEXT)""")
    conn.commit()
    return conn


@pytest.fixture
def db():
    conn = _make_db()
    yield conn
    conn.close()


def run(source, batch, storage, db, **kw):
    return run_dq_pipeline(source, batch, rules_path=RULES_PATH, storage=storage, conn=db,
                           push_metrics=False, **kw)


def count(db, table, where=""):
    return db.execute(f"SELECT COUNT(*) FROM {table} {where}").fetchone()[0]


def seed_patients_master(storage, db):
    """Load the CLEAN patients master (what curated.patients looks like in production)."""
    df = pd.read_csv(FIXTURES / "reference" / "patients_clean.csv", dtype=str)
    df["source_pipeline"], df["batch_id"], df["ingested_at"] = "patients", SEED, "2026-11-25T22:00:00Z"
    storage.write_bytes(f"staging/patients/batch_id={SEED}/data.csv", df.to_csv(index=False).encode())
    res = run("patients", SEED, storage, db)
    assert res["rejected_records"] == 0
    return res


def patient(**over):
    row = dict(patient_id="p1", birth_date="1980-01-01", age="45", gender="F", first_name="A",
               last_name="B", city="C", state="MA", healthcare_expenses="100.5", **META)
    row.update(over)
    return row


def frame(rows):
    return clean_frame(pd.DataFrame(rows).astype(object))


def validate(rows, source, rules, refs=None):
    return validate_dataframe(frame(rows), get_source_config(rules, source), refs)


def put_staging(storage, source, batch, rows):
    df = pd.DataFrame(rows)
    storage.write_bytes(f"staging/{source}/batch_id={batch}/data.csv", df.to_csv(index=False).encode())


# ----------------------------------------------------------------------
# UNIT - the six checks
# ----------------------------------------------------------------------
def test_null_check_flags_required_columns(rules):
    res = validate([patient(), patient(patient_id=None), patient(patient_id="p3", birth_date=None),
                    patient(patient_id="p4", gender=None)], "patients", rules)
    assert len(res.valid) == 1 and len(res.rejected) == 3
    assert set(res.rejected.failed_rule) == {"null_check"}
    assert res.errors_by_rule["null_check"] == 3


def test_schema_check_types_and_allowed_values(rules):
    rows = [patient(patient_id="a", birth_date="32-13-1990"), patient(patient_id="b", birth_date="not-a-date"),
            patient(patient_id="c", birth_date="0000-00-00"), patient(patient_id="d", birth_date="1999/99/99"),
            patient(patient_id="e", age="abc"), patient(patient_id="f", gender="X"),
            patient(patient_id="g", healthcare_expenses="n/a"), patient(patient_id="ok")]
    res = validate(rows, "patients", rules)
    assert list(res.valid.patient_id) == ["ok"]
    assert set(res.rejected.failed_rule) == {"schema_check"}


def test_schema_check_text_in_numeric_lab_column(rules):
    refs = {("curated.patients", "patient_id"): {"p1"}}
    base = dict(lab_id="L1", patient_id="p1", encounter_id="e", test_date="2020-01-01", loinc_code="1",
                test_name="Glucose", result_value="90", units="mg/dL", **META)
    rows = [base] + [dict(base, lab_id=f"L{i}", result_value=v) for i, v in enumerate(["pending", "INVALID", "ERR_LAB"], 2)]
    res = validate(rows, "lab_results", rules, refs)
    assert len(res.valid) == 1
    assert set(res.rejected.failed_rule) == {"schema_check"}


def test_range_check_age_and_birth_date(rules):
    rows = [patient(patient_id="a", age="-3"), patient(patient_id="b", age="121"), patient(patient_id="c", age="160"),
            patient(patient_id="d", age="0"), patient(patient_id="e", age="120"),
            patient(patient_id="f", birth_date="2999-01-01"), patient(patient_id="g", healthcare_expenses="-5")]
    res = validate(rows, "patients", rules)
    assert sorted(res.valid.patient_id) == ["d", "e"]
    assert set(res.rejected.failed_rule) == {"range_check"}
    assert "age=" in res.rejected.rejection_reason.iloc[0]


def test_medical_range_check_per_test_name(rules):
    refs = {("curated.patients", "patient_id"): {"p1"}}

    def lab(i, name, v):
        return dict(lab_id=f"L{i}", patient_id="p1", encounter_id="e", test_date="2020-01-01", loinc_code="1",
                    test_name=name, result_value=str(v), units="u", **META)

    rows = [lab(1, "Glucose", 96.9), lab(2, "Glucose", -50), lab(3, "Glucose", 1500), lab(4, "Glucose", 40),
            lab(5, "Glucose", 500), lab(6, "Hemoglobin", 45), lab(7, "Hemoglobin", 13.2),
            lab(8, "Some New Test", 99999)]   # unknown test names are not range-checked
    res = validate(rows, "lab_results", rules, refs)
    assert sorted(res.valid.lab_id) == ["L1", "L4", "L5", "L7", "L8"]
    assert set(res.rejected.failed_rule) == {"range_check"}
    reasons = " ".join(res.rejected.rejection_reason)
    assert "Glucose" in reasons and "Hemoglobin" in reasons


def test_date_order_discharge_before_admission(rules):
    refs = {("curated.patients", "patient_id"): {"p1"}}
    base = dict(admission_id="A1", patient_id="p1", admission_date="2020-01-02 10:00:00",
                discharge_date="2020-01-02 11:00:00", encounter_class="inpatient",
                department_description="d", total_claim_cost="10", **META)
    rows = [base, dict(base, admission_id="A2", discharge_date="2020-01-01 09:00:00"),
            dict(base, admission_id="A3", discharge_date="2020-01-02 10:00:00")]  # equal is allowed
    res = validate(rows, "admissions", rules, refs)
    assert sorted(res.valid.admission_id) == ["A1", "A3"]
    assert res.rejected.failed_rule.tolist() == ["range_check"]
    assert "earlier than admission_date" in res.rejected.rejection_reason.iloc[0]


def test_duplicate_check_keeps_first_valid_occurrence(rules):
    rows = [patient(patient_id="d1", age="999"),        # first copy is INVALID (range)
            patient(patient_id="d1", age="40"),         # valid copy -> must survive
            patient(patient_id="d1", age="41"),         # real duplicate -> rejected
            patient(patient_id="u1")]
    res = validate(rows, "patients", rules)
    assert sorted(res.valid.patient_id) == ["d1", "u1"]
    assert res.valid[res.valid.patient_id == "d1"].age.iloc[0] == 40
    assert sorted(res.rejected.failed_rule) == ["duplicate_check", "range_check"]


def test_referential_integrity_against_curated(rules):
    refs = {("curated.patients", "patient_id"): {"p1"}}
    base = dict(lab_id="L1", patient_id="p1", encounter_id="e", test_date="2020-01-01", loinc_code="1",
                test_name="Glucose", result_value="90", units="mg/dL", **META)
    res = validate([base, dict(base, lab_id="L2", patient_id="ghost")], "lab_results", rules, refs)
    assert res.valid.lab_id.tolist() == ["L1"]
    assert res.rejected.failed_rule.tolist() == ["referential_integrity"]
    assert "ghost" in res.rejected.rejection_reason.iloc[0]


def test_row_count_check_and_missing_columns(rules):
    cfg = get_source_config(rules, "admissions")
    assert check_row_count(0, cfg) is not None
    assert check_row_count(1, cfg) is None
    with pytest.raises(SchemaMismatchError):
        check_columns(pd.DataFrame({"patient_id": ["x"]}), cfg)


def test_one_quarantine_row_per_record_with_all_reasons(rules):
    res = validate([patient(patient_id=None, age="999")], "patients", rules)
    assert len(res.rejected) == 1
    row = res.rejected.iloc[0]
    assert row.failed_rule == "null_check"                       # first rule wins as the label
    assert "patient_id is null" in row.rejection_reason and "age=" in row.rejection_reason
    assert "range_check" in row.rules_hit
    assert json.loads(row.raw_payload)["age"] == "999"


def test_parse_series_edge_cases():
    s = pd.Series(["1", "2.5", "x", None, "inf"], dtype=object)
    parsed, bad = parse_series(s, "float")
    assert bad.tolist() == [False, False, True, False, True]
    _, bad_int = parse_series(s, "int")
    assert bad_int.tolist() == [False, True, True, False, True]
    d, bad_d = parse_series(pd.Series(["2020-02-30", "2020-02-28 10:00:00", "20200228", None], dtype=object), "date")
    assert bad_d.tolist() == [True, False, True, False]


def test_config_validation_rejects_bad_rules():
    raw = yaml.safe_load(RULES_PATH.read_text())
    raw["sources"]["patients"]["columns"]["age"]["type"] = "money"
    with pytest.raises(ConfigError):
        load_rules(raw)
    raw = yaml.safe_load(RULES_PATH.read_text())
    raw["sources"]["patients"]["primary_key"] = "does_not_exist"
    with pytest.raises(ConfigError):
        load_rules(raw)
    raw = yaml.safe_load(RULES_PATH.read_text())
    raw["sources"]["patients"]["curated_table"] = "curated.patients; DROP TABLE x"
    with pytest.raises(ConfigError):
        load_rules(raw)


# ----------------------------------------------------------------------
# INTEGRATION - real sample batches
# ----------------------------------------------------------------------
def test_patients_normal_batch_passes_and_routes_rows(storage, db):
    res = run("patients", NORMAL, storage, db)
    assert res["status"] == "SUCCESS"
    assert (res["total_records"], res["valid_records"], res["rejected_records"]) == (1012, 932, 80)
    assert res["rejection_rate_pct"] == 7.91 and res["rejection_rate_pct"] <= 15
    assert sum(res["errors_by_rule"].values()) == res["rejected_records"]
    assert count(db, "curated.patients") == 932
    assert count(db, "quarantine.rejected_records", "WHERE source_pipeline='patients'") == 80
    # the same rows exist as files in the lake
    assert (storage.root / f"curated/patients/batch_id={NORMAL}/data.csv").exists()
    assert (storage.root / f"quarantine/patients/batch_id={NORMAL}/rejected.csv").exists()
    # every quarantine record carries source_pipeline, batch_id, failed_rule, reason, payload
    rows = db.execute("SELECT source_pipeline, batch_id, failed_rule, rejection_reason, raw_payload, detected_at "
                      "FROM quarantine.rejected_records").fetchall()
    assert all(all(c for c in r) for r in rows)
    assert {r[1] for r in rows} == {NORMAL}
    assert all(isinstance(json.loads(r[4]), dict) for r in rows)
    audit = db.execute("SELECT status, total_records, valid_records, rejected_records FROM audit.pipeline_runs").fetchall()
    assert audit == [("SUCCESS", 1012, 932, 80)]


def test_audit_matches_quarantine_by_rule(storage, db):
    res = run("patients", NORMAL, storage, db)
    by_rule = dict(db.execute("SELECT failed_rule, COUNT(*) FROM quarantine.rejected_records GROUP BY failed_rule"))
    expected = {k: v for k, v in res["errors_by_rule"].items() if v}
    assert by_rule == expected   # Grafana (Postgres) == Prometheus (result dict)


def test_labs_and_admissions_normal_batches_pass_with_complete_patient_master(storage, db):
    seed_patients_master(storage, db)
    labs = run("lab_results", NORMAL, storage, db)
    adm = run("admissions", NORMAL, storage, db)
    assert labs["status"] == adm["status"] == "SUCCESS"
    assert labs["rejection_rate_pct"] == 8.0 and adm["rejection_rate_pct"] == 7.87
    assert labs["errors_by_rule"]["referential_integrity"] == 84      # the injected fake patient_ids
    assert adm["errors_by_rule"]["duplicate_check"] == 24
    assert count(db, "curated.lab_results") == labs["valid_records"] == 2760
    assert count(db, "curated.admissions") == adm["valid_records"] == 1404


def test_end_to_end_sequential_normal_run_passes_all_3_pipelines(storage, db):
    """End-to-end Airflow order: patients -> lab_results -> admissions on NORMAL batch.
    With child-table threshold at 25%, normal cascading FK orphans (~17% labs, ~21% admissions)
    are quarantined cleanly while valid rows promote to Curated, and BREACH (~37%) still fails."""
    p = run("patients", NORMAL, storage, db)
    l = run("lab_results", NORMAL, storage, db)
    a = run("admissions", NORMAL, storage, db)
    assert p["status"] == l["status"] == a["status"] == "SUCCESS"
    assert p["rejection_rate_pct"] < 15.0
    assert l["rejection_rate_pct"] < 25.0 and l["errors_by_rule"]["referential_integrity"] > 250
    assert a["rejection_rate_pct"] < 25.0 and a["errors_by_rule"]["referential_integrity"] > 100
    assert count(db, "curated.patients") == p["valid_records"] == 932
    assert count(db, "curated.lab_results") == l["valid_records"] > 2400
    assert count(db, "curated.admissions") == a["valid_records"] > 1150


def test_breach_batch_fails_and_loads_nothing(storage, db):
    seed_patients_master(storage, db)
    with pytest.raises(DataQualityThresholdExceededError) as ei:
        run("lab_results", BREACH, storage, db)
    r = ei.value.result
    assert r["status"] == "FAILED" and r["error_type"] == "THRESHOLD_EXCEEDED"
    assert r["rejection_rate_pct"] > 25 and r["valid_records"] + r["rejected_records"] == 3000
    assert count(db, "curated.lab_results") == 0                                  # nothing promoted
    assert count(db, "quarantine.rejected_records", f"WHERE batch_id='{BREACH}'") == r["rejected_records"]
    st, et = db.execute("SELECT status, error_type FROM audit.pipeline_runs WHERE batch_id=?", (BREACH,)).fetchone()
    assert (st, et) == ("FAILED", "THRESHOLD_EXCEEDED")


def test_empty_file_fails_the_batch(storage, db):
    seed_patients_master(storage, db)
    with pytest.raises(EmptyBatchError) as ei:
        run("admissions", EMPTY, storage, db)
    assert isinstance(ei.value, DataQualityThresholdExceededError)
    assert ei.value.result["total_records"] == 0 and ei.value.result["errors_by_rule"]["row_count_check"] == 1
    assert db.execute("SELECT status, error_type FROM audit.pipeline_runs WHERE batch_id=?", (EMPTY,)).fetchone() \
        == ("FAILED", "EMPTY_BATCH")


def test_zero_byte_file_is_also_an_empty_batch(storage, db):
    storage.write_bytes("staging/admissions/batch_id=zero/data.csv", b"")
    with pytest.raises(EmptyBatchError):
        run("admissions", "zero", storage, db)


def test_missing_staging_file_and_unknown_source(storage, db):
    with pytest.raises(StagingFileNotFoundError):
        run("patients", "no_such_batch", storage, db)
    with pytest.raises(ConfigError):
        run("pharmacy", "b", storage, db)


def test_rerun_is_idempotent_no_duplicates_in_curated(storage, db):
    run("patients", NORMAL, storage, db)
    first = count(db, "curated.patients")
    run("patients", NORMAL, storage, db)                       # Airflow Clear / Rerun
    assert count(db, "curated.patients") == first == 932
    assert count(db, "quarantine.rejected_records") == 80      # replaced, not doubled
    assert count(db, "audit.pipeline_runs") == 2               # history of both runs is kept


def test_failure_recovery_flow_fail_fix_rerun_success(storage, db):
    """Day-3 rehearsal: bad batch -> FAILED -> fixed batch re-uploaded -> SUCCESS, no duplicates."""
    seed_patients_master(storage, db)
    bad = f"staging/lab_results/batch_id={BREACH}/data.csv"
    with pytest.raises(DataQualityThresholdExceededError):
        run("lab_results", BREACH, storage, db)
    assert count(db, "curated.lab_results") == 0
    # E1 repairs the data and re-uploads it under the SAME batch_id
    shutil.copy(FIXTURES / "staging" / "lab_results" / f"batch_id={NORMAL}" / "data.csv", storage.root / bad)
    res = run("lab_results", BREACH, storage, db)
    assert res["status"] == "SUCCESS"
    assert count(db, "curated.lab_results") == res["valid_records"]
    assert count(db, "quarantine.rejected_records", f"WHERE batch_id='{BREACH}'") == res["rejected_records"]  # old failed rows replaced
    statuses = [r[0] for r in db.execute("SELECT status FROM audit.pipeline_runs WHERE batch_id=? ORDER BY finished_at", (BREACH,))]
    assert statuses == ["FAILED", "SUCCESS"]


def test_threshold_boundary_is_inclusive_at_15_percent(storage, db):
    rows = lambda n_bad: [patient(patient_id=f"p{i}", age="999" if i < n_bad else "30") for i in range(20)]
    put_staging(storage, "patients", "b15", rows(3))           # 3/20 = 15.0%  -> passes
    assert run("patients", "b15", storage, db)["status"] == "SUCCESS"
    put_staging(storage, "patients", "b20", rows(4))           # 4/20 = 20.0%  -> fails
    with pytest.raises(DataQualityThresholdExceededError):
        run("patients", "b20", storage, db)


def test_new_pipeline_is_added_with_yaml_only(storage, db):
    """'Add a 5th pipeline in 2 minutes': one YAML block, zero Python."""
    raw = yaml.safe_load(RULES_PATH.read_text())
    raw["sources"]["medications"] = {
        "curated_table": "curated.medications",
        "primary_key": "med_id",
        "columns": {
            "med_id": {"type": "string", "required": True},
            "patient_id": {"type": "string", "required": True},
            "daily_dose_mg": {"type": "float", "required": True},
        },
        "ranges": [{"column": "daily_dose_mg", "min": 0, "max": 5000}],
        "referential": [{"column": "patient_id", "ref_table": "curated.patients", "ref_column": "patient_id"}],
    }
    seed_patients_master(storage, db)
    known = pd.read_csv(FIXTURES / "reference" / "patients_clean.csv").patient_id.iloc[0]
    rows = [dict(med_id=f"m{i}", patient_id=known, daily_dose_mg=100, **META) for i in range(9)]
    rows.append(dict(med_id="m9", patient_id=known, daily_dose_mg=99999, **META))       # 1/10 bad = 10%
    put_staging(storage, "medications", "med_b1", rows)
    res = run_dq_pipeline("medications", "med_b1", rules_path=raw, storage=storage, conn=db, push_metrics=False)
    assert res["status"] == "SUCCESS" and res["valid_records"] == 9 and res["errors_by_rule"]["range_check"] == 1
    assert count(db, "curated.medications") == 9


def test_metrics_hook_receives_result_even_on_failure(storage, db, monkeypatch):
    import sys, types
    captured = []
    pkg = types.ModuleType("src.observability"); mod = types.ModuleType("src.observability.metrics")
    mod.push_dq_metrics = lambda result: captured.append(result)
    monkeypatch.setitem(sys.modules, "src.observability", pkg)
    monkeypatch.setitem(sys.modules, "src.observability.metrics", mod)
    run_dq_pipeline("patients", NORMAL, rules_path=RULES_PATH, storage=storage, conn=db, push_metrics=True)
    with pytest.raises(EmptyBatchError):
        run_dq_pipeline("admissions", EMPTY, rules_path=RULES_PATH, storage=storage, conn=db, push_metrics=True)
    assert [c["status"] for c in captured] == ["SUCCESS", "FAILED"]
    assert {"duration_seconds", "total_records", "valid_records", "rejected_records",
            "rejection_rate_pct", "errors_by_rule", "source_pipeline"} <= set(captured[0])


# ----------------------------------------------------------------------
# DDL <-> engine consistency (runs everywhere, no Postgres needed)
# ----------------------------------------------------------------------
def _ddl_columns():
    sql = (ROOT / "sql" / "init_schemas.sql").read_text()
    tables = {}
    for m in re.finditer(r"CREATE TABLE IF NOT EXISTS (\w+)\.(\w+) \((.*?)\n\);", sql, re.S):
        cols = set()
        for line in m.group(3).splitlines():
            line = line.strip()
            if not line or line.startswith(("--", "CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "UNIQUE")):
                continue
            cols.add(line.split()[0])
        tables[f"{m.group(1)}.{m.group(2)}"] = cols
    return tables


def test_init_schemas_sql_matches_engine_columns(rules):
    ddl = _ddl_columns()
    for source, cfg in rules["sources"].items():
        expected = set(cfg["columns"]) | {"loaded_at"}
        assert ddl[cfg["curated_table"]] == expected, source
    assert set(router.QUARANTINE_COLUMNS) <= ddl["quarantine.rejected_records"]
    assert ddl["quarantine.rejected_records"] - set(router.QUARANTINE_COLUMNS) == {"id"}
    assert ddl["audit.pipeline_runs"] == set(router.AUDIT_COLUMNS)


# ----------------------------------------------------------------------
# POSTGRES end-to-end (CI)
# ----------------------------------------------------------------------
@pytest.mark.postgres
def test_postgres_end_to_end(storage):
    dsn = os.getenv("DQ_TEST_PG_DSN")
    if not dsn:
        pytest.skip("DQ_TEST_PG_DSN not set")
    psycopg2 = pytest.importorskip("psycopg2")
    conn = psycopg2.connect(dsn)
    try:
        cur = conn.cursor()
        cur.execute("DROP SCHEMA IF EXISTS curated CASCADE; DROP SCHEMA IF EXISTS quarantine CASCADE; "
                    "DROP SCHEMA IF EXISTS audit CASCADE;")
        cur.execute((ROOT / "sql" / "init_schemas.sql").read_text())
        conn.commit()

        seed_patients_master(storage, conn)
        res = run("patients", NORMAL, storage, conn)
        assert res["status"] == "SUCCESS" and res["rejected_records"] == 80

        labs = run("lab_results", NORMAL, storage, conn)
        assert labs["status"] == "SUCCESS"
        run("lab_results", NORMAL, storage, conn)                      # idempotent re-run
        cur.execute("SELECT COUNT(*) FROM curated.lab_results"); n_labs = cur.fetchone()[0]
        assert n_labs == labs["valid_records"]
        cur.execute("SELECT COUNT(*) FROM quarantine.rejected_records WHERE source_pipeline='lab_results'")
        assert cur.fetchone()[0] == labs["rejected_records"]
        cur.execute("SELECT raw_payload->>'lab_id' FROM quarantine.rejected_records WHERE source_pipeline='lab_results' LIMIT 1")
        assert cur.fetchone()[0].startswith("LAB-")
        cur.execute("SELECT COUNT(*) FROM audit.pipeline_runs WHERE source_pipeline='lab_results' AND status='SUCCESS'")
        assert cur.fetchone()[0] == 2

        with pytest.raises(DataQualityThresholdExceededError):
            run("lab_results", BREACH, storage, conn)
        cur.execute("SELECT status, error_type FROM audit.pipeline_runs WHERE batch_id=%s", (BREACH,))
        assert cur.fetchone() == ("FAILED", "THRESHOLD_EXCEEDED")
        cur.execute("SELECT COUNT(*) FROM quarantine.v_rejections_by_rule")
        assert cur.fetchone()[0] > 0
    finally:
        conn.close()
