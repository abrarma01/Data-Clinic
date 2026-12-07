# 📘 Data-Clinic — Complete Technical Documentation

**Platform:** Data Quality & Pipeline Observability Platform (Healthcare Domain)  
**Datasets:** Synthea Medical Feeds (`patients`, `lab_results`, `admissions`)  
**Stack:** Azure ADLS Gen2 · Python 3.12 · Apache Airflow · PostgreSQL 16 · Prometheus & Pushgateway · Grafana · Docker Compose · GitHub Actions CI

---

## Table of Contents

1. [Architecture Overview & Design Decisions](#1-architecture-overview--design-decisions)
2. [Cross-Team Integration Contracts](#2-cross-team-integration-contracts)
3. [Data Dictionary & Schema Contracts (E1)](#3-data-dictionary--schema-contracts-e1)
4. [Controlled Fault Injection Matrix (E1)](#4-controlled-fault-injection-matrix-e1)
5. [Centralized Data Quality Engine & Extensibility (E2)](#5-centralized-data-quality-engine--extensibility-e2)
6. [PostgreSQL Data Warehouse Schema & Views (E2)](#6-postgresql-data-warehouse-schema--views-e2)
7. [Apache Airflow Orchestration & Failure-Recovery Runbook (E3)](#7-apache-airflow-orchestration--failure-recovery-runbook-e3)
8. [Observability, Prometheus Metrics & Alerting Reference (E4)](#8-observability-prometheus-metrics--alerting-reference-e4)
9. [CI/CD & Automated Testing](#9-cicd--automated-testing)
10. [Configuration, Security & Troubleshooting](#10-configuration-security--troubleshooting)

---

## 1. Architecture Overview & Design Decisions

![System Architecture](images/architecture.jpg)

### Why a `3 + 1` Architecture?
Instead of embedding duplicated validation logic inside every ETL script, **Data-Clinic** separates **data movement** from **data quality governance**:

1. **Source Ingestion Layer (`E1` — 3 Independent Pipelines):**
   - Mirrors existing production hospital pipelines (`patients`, `lab_results`, `admissions`).
   - Archives untouched original CSVs into **ADLS Gen2 `raw/`** as an immutable source of truth.
   - Simulates real-world upstream data corruption via `fault_injector.py` and stamps every row with 3 mandatory lineage columns (`source_pipeline`, `batch_id`, `ingested_at`) before uploading to **ADLS Gen2 `staging/`**.
2. **Centralized Data Quality Layer (`E2` — Pipeline #4):**
   - A single, reusable, config-driven validation engine (`src/dq_engine/`) powered entirely by `config/dq_rules.yaml`.
   - Reads any source's staging batch from ADLS Gen2, applies all **6 validation checks**, evaluates the **Threshold Gate**, and routes records deterministically into **Curated**, **Quarantine (Dead-Letter)**, and **Audit** targets.
3. **Orchestration Layer (`E3` — Apache Airflow + Docker):**
   - Coordinates the 3 ingestion DAGs with a readiness gate (`ShortCircuitOperator`) that automatically triggers `dag_centralized_dq` once all 3 sources for a `batch_id` have landed.
   - Enforces referential integrity ordering: **`dq_patients` runs first**; only upon success do **`dq_lab_results` and `dq_admissions` run in parallel**.
4. **Observability Layer (`E4` — Prometheus + Pushgateway + Grafana + Webhooks):**
   - Because batch jobs are short-lived, pipelines push metrics to **Prometheus Pushgateway (`:9091`)**, which **Prometheus (`:9090`)** scrapes every `15s` with `honor_labels: true`.
   - **Grafana** visualizes live time-series metrics from Prometheus alongside live row-level rejection logs directly from PostgreSQL.

```mermaid
flowchart LR
    subgraph E1["E1: Source Ingestion"]
        S["Synthea CSVs<br/>(Patients, Labs, Admissions)"] --> FI["Fault Injector + Metadata<br/>(normal / breach / empty)"]
        FI --> RAW["ADLS Gen2: raw/"]
        FI --> STG["ADLS Gen2: staging/"]
    end

    subgraph E2["E2: Centralized DQ Engine"]
        STG --> VAL["6 Config-Driven Checks<br/>(dq_rules.yaml)"]
        VAL --> GATE{"Threshold Gate<br/>& Row Count > 0"}
        GATE -- "Pass" --> CUR["Curated Layer<br/>PostgreSQL curated.* + ADLS"]
        GATE -- "Invalid Rows / Breach" --> QUA["Quarantine / Dead-Letter<br/>quarantine.rejected_records + ADLS"]
        GATE --> AUD["Audit Log<br/>audit.pipeline_runs"]
    end

    subgraph E4["E4: Observability & Alerts"]
        FI -. "push_ingestion_metrics()" .-> PGW["Pushgateway :9091"]
        GATE -. "push_dq_metrics()" .-> PGW
        PGW --> PROM["Prometheus :9090"]
        PROM --> GRAF["Grafana :3000"]
        QUA --> GRAF
        GATE -. "Airflow on_failure_callback" .-> HOOK["Discord / Slack Webhook"]
    end
```

---

## 2. Cross-Team Integration Contracts

All 4 engineers integrate cleanly through 5 strict technical contracts:

| Contract # | From ➔ To | Location | Technical Specification |
| :---: | :--- | :--- | :--- |
| **#1** | `E1 ➔ E2` | Azure ADLS Gen2 | Staging path: `staging/{source}/batch_id={batch_id}/data.csv` with mandatory columns `source_pipeline`, `batch_id`, `ingested_at` |
| **#2** | `E1 ➔ E3` | `src/ingestion/*_pipeline.py` | Standardized entrypoint: `run_ingestion(batch_id, scenario="normal") -> dict` |
| **#3** | `E2 ➔ E3` | `src/dq_engine/runner.py` | Standardized entrypoint: `run_dq_pipeline(source_pipeline, batch_id) -> dict` (raises `DataQualityThresholdExceededError` / `EmptyBatchError` on failure) |
| **#4** | `E4 ➔ E1, E2, E3` | `src/observability/{metrics,alerting}.py` | `push_ingestion_metrics(summary)`, `push_dq_metrics(result, retry_count=0)`, and Airflow callback `send_failure_alert(context)` |
| **#5** | `E2 ➔ E3 & E4` | `postgres-dw:5432` (`sql/init_schemas.sql`) | Auto-initialized idempotent schemas (`curated`, `quarantine`, `audit`) + 4 Grafana SQL views |

---

## 3. Data Dictionary & Schema Contracts (E1)

Defined in [`config/schemas.json`](../config/schemas.json) and enforced in [`config/dq_rules.yaml`](../config/dq_rules.yaml).

### ADLS Gen2 Lakehouse Layout
| Layer | Path Pattern | Purpose |
| :--- | :--- | :--- |
| **Raw** | `raw/{source}/dt=YYYY-MM-DD/{source}.csv` | Untouched clean source backup |
| **Staging** | `staging/{source}/batch_id={batch_id}/data.csv` | Incoming batch with lineage metadata (input to DQ Engine) |
| **Curated** | `curated/{source}/batch_id={batch_id}/data.csv` | Validated clean records |
| **Quarantine** | `quarantine/{source}/batch_id={batch_id}/rejected.csv` | Isolated rejected records with failure reasons |

### Mandatory Lineage Columns (Every Staging File)
| Column | Type | Description |
| :--- | :--- | :--- |
| `source_pipeline` | `string` | Source identifier (`patients`, `lab_results`, or `admissions`) |
| `batch_id` | `string` | Unique batch run identifier (e.g., `batch_20261206_normal_001`) |
| `ingested_at` | `datetime (UTC)` | ISO-8601 ingestion timestamp |

### Dataset 1: `patients` (~1,000 rows | PK: `patient_id` | Threshold: `15%`)
| Column | Type | Required | Constraints |
| :--- | :--- | :-: | :--- |
| `patient_id` | `string` | Yes | Unique Primary Key |
| `birth_date` | `date` | Yes | `1900-01-01` to `today` |
| `age` | `int` | Yes | `0` to `120` |
| `gender` | `string` | Yes | Allowed: `M`, `F` |
| `first_name` / `last_name` | `string` | Yes | Non-null |
| `city` / `state` | `string` | No | Optional location fields |
| `healthcare_expenses` | `float` | Yes | `0` to `5,000,000` |

### Dataset 2: `lab_results` (~3,000 rows | PK: `lab_id` | FK: `patient_id -> curated.patients` | Threshold: `25%`)
| Column | Type | Required | Constraints |
| :--- | :--- | :-: | :--- |
| `lab_id` | `string` | Yes | Unique Primary Key |
| `patient_id` | `string` | Yes | Must exist in `curated.patients(patient_id)` |
| `encounter_id` / `loinc_code` | `string` | No | Optional clinical references |
| `test_date` | `date` | Yes | `1900-01-01` to `today` |
| `test_name` | `string` | Yes | Drives per-test medical plausibility range |
| `result_value` | `float` | Yes | Clinical range by `test_name` (see table below) |
| `units` | `string` | Yes | Non-null measurement units |

**Clinical Plausibility Ranges (`lab_results.result_value`):**
| Test Name | Valid Min | Valid Max |
| :--- | :-: | :-: |
| Glucose | `40` | `500` |
| Hemoglobin | `5` | `22` |
| Systolic Blood Pressure | `60` | `250` |
| Diastolic Blood Pressure | `30` | `150` |
| Heart rate | `30` | `220` |
| Body Mass Index | `10` | `80` |
| Creatinine | `0.2` | `15` |
| Total Cholesterol | `70` | `500` |

### Dataset 3: `admissions` (~1,500 rows | PK: `admission_id` | FK: `patient_id -> curated.patients` | Threshold: `25%`)
| Column | Type | Required | Constraints |
| :--- | :--- | :-: | :--- |
| `admission_id` | `string` | Yes | Unique Primary Key |
| `patient_id` | `string` | Yes | Must exist in `curated.patients(patient_id)` |
| `admission_date` | `datetime` | Yes | `1900-01-01` to `today` |
| `discharge_date` | `datetime` | Yes | Cross-column rule: **`discharge_date >= admission_date`** |
| `encounter_class` | `string` | Yes | Allowed: `wellness`, `ambulatory`, `outpatient`, `emergency`, `urgentcare`, `inpatient` |
| `department_description` | `string` | Yes | Non-null |
| `total_claim_cost` | `float` | Yes | `0` to `1,000,000` |

---

## 4. Controlled Fault Injection Matrix (E1)

`src/ingestion/fault_injector.py` supports 3 deterministic modes (seeded via `--seed 42`):

| Mode | Injected Error Rate | Purpose |
| :--- | :--- | :--- |
| **`normal`** | ~6–10% direct faults per source | Demonstrates partial quarantine: clean rows enter `curated.*`, bad rows are isolated in `quarantine.rejected_records` |
| **`breach`** | >25–35% severe faults | Demonstrates Threshold Gate failure (`DataQualityThresholdExceededError`), Airflow retries, and live alerting |
| **`empty`** | 0 rows (header-only CSV) | Demonstrates Row-Count Gate failure (`EmptyBatchError`) and `ZeroProcessedRows` alert |

**Injected Fault Types by Source:**
- **Patients:** Null `patient_id`/`birth_date`/`gender`, duplicate `patient_id`, invalid dates, negative or `>120` ages.
- **Lab Results:** Unregistered orphan `patient_id`, impossible lab values (e.g., Glucose `-50` / `1500`), text strings inside numeric `result_value` (e.g., `"Hemoglobin 45"`).
- **Admissions:** Unregistered orphan `patient_id`, `discharge_date` earlier than `admission_date`, duplicate `admission_id`, and `empty` (0-row) file scenario.

---

## 5. Centralized Data Quality Engine & Extensibility (E2)

![Data Quality Threshold Gate & Failure-Recovery Lifecycle](images/dq_flow_recovery.jpg)

### Execution Pipeline (`src/dq_engine/runner.py`)
For each call to `run_dq_pipeline(source_pipeline, batch_id)`:
1. **Read Staging (`reader.py`):** Loads `staging/{source}/batch_id={batch_id}/data.csv` from ADLS Gen2 (or local storage fallback).
2. **Structural & Row-Count Pre-Check (`validators.py`):** Verifies required columns exist and row count `>= min_rows` (`1`). If empty, logs `FAILED` to `audit.pipeline_runs` and raises `EmptyBatchError`.
3. **Reference Lookup (`router.py`):** Fetches valid primary keys from `curated.patients` for child-table foreign key validation.
4. **Row-Level Validation (`validators.py`):** Evaluates all 6 checks and attaches every failing rule + human-readable `rejection_reason` to invalid rows.
5. **Threshold Gate:**
   - **Pass (`rejection_rate <= max_rejection_rate`):** Upserts valid rows into `curated.<table>` (idempotent on PK so reruns never duplicate!), writes rejected rows to `quarantine.rejected_records` + ADLS `quarantine/`, logs `status = 'SUCCESS'` to `audit.pipeline_runs`, and pushes metrics to E4.
   - **Breach (`rejection_rate > max_rejection_rate`):** Writes **zero rows** to `curated.*`, preserves rejected rows in `quarantine.rejected_records` for forensic investigation, logs `status = 'FAILED'` to `audit.pipeline_runs`, pushes `FAILED` metrics, and raises `DataQualityThresholdExceededError`.

> **Why is `max_rejection_rate` 15% for `patients` and 25% for `lab_results`/`admissions`?**  
> Because quarantined patients (~8%) cascade into child tables as orphan foreign keys (~8–12%) on top of each child table's own direct faults (~8%). A 25% child threshold lets normal runs pass while still failing `breach` runs (~37%) cleanly.

### How to Add a 4th Source Pipeline in 2 Minutes (Zero Python Required!)
Add a new block under `sources:` in [`config/dq_rules.yaml`](../config/dq_rules.yaml):

```yaml
sources:
  medications:
    curated_table: curated.medications
    primary_key: medication_id
    max_rejection_rate: 0.20
    columns:
      medication_id: {type: string, required: true}
      patient_id:    {type: string, required: true}
      prescribed_at: {type: date,   required: true}
      dosage_mg:     {type: float,  required: true}
    unique:
      - [medication_id]
    referential:
      - {column: patient_id, ref_table: curated.patients, ref_column: patient_id}
    ranges:
      - {column: dosage_mg, min: 0.1, max: 5000}
```
The Centralized DQ Engine automatically validates it, auto-creates `curated.medications` if missing, isolates bad records into `quarantine.rejected_records`, logs runs in `audit.pipeline_runs`, and publishes Prometheus metrics under `pipeline="medications"`.

---

## 6. PostgreSQL Data Warehouse Schema & Views (E2)

Initialized automatically by `postgres-dw` from [`sql/init_schemas.sql`](../sql/init_schemas.sql) (accessible on host port `5433`, internal `postgres-dw:5432`, DB `healthcare_dq`).

### Core Tables
| Schema.Table | Role | Key Columns |
| :--- | :--- | :--- |
| `curated.patients` | Clean validated patients | `patient_id` (PK), demographics, expenses, lineage metadata, `loaded_at` |
| `curated.lab_results` | Clean validated lab tests | `lab_id` (PK), `patient_id` (FK), `test_name`, `result_value`, lineage metadata |
| `curated.admissions` | Clean validated hospital stays | `admission_id` (PK), `patient_id` (FK), `admission_date`, `discharge_date` (`CHECK >=`), lineage |
| `quarantine.rejected_records` | Dead-letter table for every bad record | `id`, `source_pipeline`, `batch_id`, `record_key`, `row_number`, `failed_rule`, `rejection_reason`, `raw_payload` (`JSONB`), `detected_at` |
| `audit.pipeline_runs` | Execution audit trail (success & failures) | `run_id` (PK), `source_pipeline`, `batch_id`, `status`, `error_type`, `total/valid/rejected_records`, `rejection_rate`, `duration_seconds`, `errors_by_rule` (`JSONB`) |

### Pre-Built Analytical Views (Used by Grafana)
- `quarantine.v_recent_rejections` — Latest quarantined records ordered by `detected_at DESC` for live dashboard drill-down.
- `quarantine.v_rejections_by_rule` — Rejected row counts grouped by `(source_pipeline, batch_id, failed_rule)`.
- `audit.v_latest_run_per_source` — Most recent execution snapshot per pipeline.
- `audit.v_pipeline_health_summary` — Aggregated success/failure counts, average rejection %, and average latency per pipeline.

---

## 7. Apache Airflow Orchestration & Failure-Recovery Runbook (E3)

### DAG Topology
1. **`dag_ingest_patients`**, **`dag_ingest_lab_results`**, **`dag_ingest_admissions`**
   - Task chain: `resolve_batch` ➔ `run_ingestion` ➔ `mark_ingested` ➔ `all_sources_ready` (`ShortCircuitOperator`) ➔ `trigger_dq` (`TriggerDagRunOperator`).
   - Parameters: `scenario` (`normal` | `breach` | `empty`), `batch_id` (auto-generated if blank).
2. **`dag_centralized_dq`**
   - Triggered automatically once all 3 sources for a `batch_id` finish ingesting.
   - Execution order:
     ```text
     dq_patients ──▶ [ dq_lab_results , dq_admissions ]
     ```
   - Reliability settings (`dags/common.py`): `retries=2`, `retry_delay=timedelta(seconds=30)`, `on_failure_callback=failure_callback` (forwards critical embed to Discord/Slack via `src/observability/alerting.py`).

### Failure-Recovery Demo Runbook (Step-by-Step)
1. **Trigger a Deliberate Failure:**
   In Airflow UI (`http://localhost:8080`), trigger `dag_ingest_lab_results` with `{"scenario": "breach", "batch_id": "batch_demo_recovery_001"}` (and `normal` for `patients` and `admissions` with the same `batch_id`).
2. **Observe Automated Retries & Alerting:**
   - `dag_centralized_dq` runs `dq_patients` (Success), then `dq_lab_results` fails with `DataQualityThresholdExceededError` (~37% > 25%).
   - Airflow automatically retries **2 times** (30s apart).
   - After retries exhaust, `on_failure_callback` sends a red critical alert to **Discord/Slack**, Prometheus triggers `PipelineFailed` & `RejectionRateCritical`, and `audit.pipeline_runs` records `FAILED`.
   - Confirm `curated.lab_results` has **zero** rows from the breached batch, while `quarantine.rejected_records` holds the forensic evidence.
3. **Remediate & Recover:**
   - Re-trigger `dag_ingest_lab_results` with `{"scenario": "normal", "batch_id": "batch_demo_recovery_001"}` to overwrite the staging batch with clean data.
   - In Airflow UI, open the failed `dag_centralized_dq` run, select `dq_lab_results`, and click **Clear Task** (rerun).
4. **Verify Full Recovery:**
   - `dq_lab_results` turns **Green (Success)**.
   - PostgreSQL `curated.lab_results` contains the clean rows with **zero duplicates** (idempotent upsert).
   - Prometheus/Grafana metrics return to `pipeline_status = 1` and alerts transition to **Resolved**.

---

## 8. Observability, Prometheus Metrics & Alerting Reference (E4)

### Exported Metrics (`src/observability/metrics.py`)
| Metric Name | Labels | Description |
| :--- | :--- | :--- |
| `pipeline_status` | `pipeline`, `stage` | `1` = SUCCESS, `0` = FAILED |
| `pipeline_processed_rows` | `pipeline`, `stage` | Total records processed |
| `pipeline_valid_rows` | `pipeline` | Records passing validation |
| `pipeline_rejected_rows` | `pipeline` | Records isolated to Quarantine |
| `pipeline_rejection_rate` | `pipeline` | Rejection percentage (`0–100%`) |
| `pipeline_quality_score` | `pipeline` | Quality score (`100 - rejection_rate`) |
| `pipeline_duration_seconds` | `pipeline`, `stage` | Execution runtime in seconds |
| `pipeline_retry_count` | `pipeline` | Number of Airflow retries attempted |
| `dq_check_failures_total` | `pipeline`, `rule_name` | Rejected row count per DQ rule |

### Configured Alert Rules (`monitoring/prometheus/alert_rules.yml` & Grafana Provisioning)
| Alert Rule | Severity | Trigger Condition |
| :--- | :---: | :--- |
| **`PipelineFailed`** | Critical | `pipeline_status == 0` |
| **`RejectionRateWarning`** | Warning | `15% < pipeline_rejection_rate <= 25%` on `lab_results` / `admissions` (when rows > 0) |
| **`RejectionRateCritical`** | Critical | `pipeline_rejection_rate > 15%` on `patients` OR `> 25%` on `lab_results` / `admissions` |
| **`ZeroProcessedRows`** | Critical | `pipeline_processed_rows{stage="dq"} == 0` |

### Grafana Provisioning
- **Datasources (`datasources.yml`):** Auto-wires `Prometheus` (`http://prometheus:9090`) and `PostgreSQL-DQ` (`postgres-dw:5432` using `$DW_POSTGRES_*` env vars).
- **Dashboards (`dashboards.yml`):** Auto-loads the **Data Quality Platform** dashboard featuring KPI cards, rejection rate & latency time-series charts, rule-failure breakdowns, and a live PostgreSQL Quarantine inspection table.

---

## 9. CI/CD & Automated Testing

Configured in [`.github/workflows/ci.yml`](../.github/workflows/ci.yml):
- **Triggers:** Every `push` to `main`, `dev`, or `feature/**`, and every `pull_request` to `main` or `dev`.
- **Environment:** `ubuntu-latest`, Python `3.12`, and a live **PostgreSQL 16** service container (`dq_user` / `healthcare_dq`).
- **Execution:** Installs `requirements.txt` and runs `pytest -v` covering:
  - All 6 DQ validation rules (unit & end-to-end live PostgreSQL tests)
  - Threshold breach & empty batch exception handling
  - Idempotent upsert / recovery verification
  - Observability metric compatibility (`push_dq_metrics`, `push_ingestion_metrics`) and Discord/Slack webhook payload formatting

---

## 10. Configuration, Security & Troubleshooting

### Environment Variables (`.env`)
Copy `.env.example` to `.env` before starting Docker. **Never commit `.env` to GitHub.**

| Variable | Example / Default | Owner |
| :--- | :--- | :---: |
| `AZURE_STORAGE_CONNECTION_STRING` | `DefaultEndpointsProtocol=https;...` | E1 |
| `ADLS_CONTAINER` | `dataclinc-datalake` *(match Azure Portal exact name)* | E1 |
| `DW_POSTGRES_HOST` / `PORT` | `postgres-dw` / `5432` (host: `5433`) | E2/E3 |
| `DW_POSTGRES_DB` / `USER` / `PASSWORD` | `healthcare_dq` / `dq_user` / `dq_pass` | E2/E3 |
| `PUSHGATEWAY_URL` | `http://pushgateway:9091` (local CLI: `http://localhost:9091`) | E4 |
| `ALERT_WEBHOOK_URL` | Discord or Slack webhook URL | E4 |

### Common Troubleshooting
- **Tables missing in `postgres-dw`:** PostgreSQL only runs `/docker-entrypoint-initdb.d/*.sql` on an empty volume. Reset with:
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **ADLS `ContainerNotFound` error:** Verify `ADLS_CONTAINER` in `.env` matches the exact container name created in Azure Portal.
- **Grafana shows `No Data` on Prometheus panels:** Verify `http://localhost:9090/targets` shows `pushgateway` as `UP` and wait `15s` (one scrape interval) after running a pipeline.
- **Port `3000` already in use:** Map Grafana to `"3001:3000"` in `docker-compose.yml` and open `http://localhost:3001`.
