# 🏥 Data-Clinic — Data Quality & Pipeline Observability Platform

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-Orchestration-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Azure ADLS Gen2](https://img.shields.io/badge/Azure-ADLS%20Gen2-0078D4?logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/en-us/products/storage/data-lake-storage/)
[![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Grafana](https://img.shields.io/badge/Grafana-Dashboards%20%26%20Alerts-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![CI](https://github.com/abrarma01/Data-Clinic/actions/workflows/ci.yml/badge.svg)](https://github.com/abrarma01/Data-Clinic/actions/workflows/ci.yml)

> **Data-Clinic** is a production-style Healthcare Data Engineering platform that simulates a cloud data provider ingesting daily hospital feeds (**Patients**, **Lab Results**, and **Admissions**), enforcing a **Centralized, Config-Driven Data Quality Engine** with automated **Quarantine / Dead-Letter isolation**, orchestrated via **Apache Airflow**, and monitored in real time with **Prometheus, Pushgateway, Grafana, and Discord/Slack Alerting**.

📖 **Looking for deep technical details, data dictionaries, SQL references, and runbooks?** Read the full [Technical Documentation](docs/DOCUMENTATION.md).

---

## 🎯 Why Data-Clinic? (Problem & Architecture)

In real healthcare analytics, bad data (null IDs, impossible vital signs, discharge dates before admission dates, orphan foreign keys, or empty extracts) silently corrupts downstream dashboards and clinical models.

**Data-Clinic solves this with a 3 + 1 decoupled architecture:**
1. **3 Independent Source Ingestion Pipelines (`E1`)** mirror existing hospital ETL feeds — landing untouched clean backups in **Azure ADLS Gen2 `raw/`**, injecting controlled bad-data scenarios (`normal`, `breach`, `empty`) + lineage metadata (`source_pipeline`, `batch_id`, `ingested_at`), and publishing to **`staging/`**.
2. **1 Centralized Data Quality Engine (`E2`)** acts as a reusable, **YAML config-driven** quality gate (`config/dq_rules.yaml`) executing **6 standardized checks**. Adding a 4th hospital feed requires **zero Python code** — only a new YAML block.
3. **Orchestration & Failure Recovery (`E3`)** runs the 3 ingestion DAGs and automatically triggers `dag_centralized_dq` in strict relational order (**`patients` first**, then **`lab_results` and `admissions` in parallel**) with automated retries and failure callbacks.
4. **Real-Time Observability & Alerting (`E4`)** streams live pipeline health, quality scores, rejection rates, rule failure breakdowns, and PostgreSQL quarantine tables into **Prometheus & Grafana** with instant **Discord/Slack webhook alerts**.

---

## 🏗️ System Architecture

![Data-Clinic End-to-End Architecture](docs/images/architecture.jpg)

---

## 🔄 Data Quality Threshold Gate & Failure-Recovery Lifecycle

![Data Quality Threshold Gate & Failure-Recovery Lifecycle](docs/images/dq_flow_recovery.jpg)

| Scenario | Behavior | Curated Layer | Quarantine & Audit | Airflow & Alerts |
| :--- | :--- | :--- | :--- | :--- |
| **`normal`** (within threshold) | Valid rows promoted; bad rows isolated | Upserted cleanly (idempotent) | Bad rows saved with exact `rejection_reason`; Audit = `SUCCESS` | Green (`pipeline_status = 1`) |
| **`breach`** (> threshold: `>15%` Patients, `>25%` Labs/Admissions) | Raises `DataQualityThresholdExceededError` | **Blocked** (zero rows loaded) | Forensic rows saved to Quarantine; Audit = `FAILED` | Retries (`x2`) ➔ Webhook Alert + Grafana Firing |
| **`empty`** (`0` rows) | Raises `EmptyBatchError` | **Blocked** | Audit = `FAILED` (`row_count_check = 1`) | Retries (`x2`) ➔ Webhook Alert + Zero-Rows Alert |
| **Recovery** (Fix source ➔ Clear & Rerun) | Re-ingests clean batch & re-validates | Idempotent upsert (no duplicates) | New `SUCCESS` audit row logged | Metrics recover ➔ Alerts **Resolved** |

---

## 🛡️ The 6 Automated Data Quality Checks

All checks are declared in [`config/dq_rules.yaml`](config/dq_rules.yaml):

| # | Check | Rule Code | Example Enforced in Healthcare Feeds |
| :-: | :--- | :--- | :--- |
| 1 | **Null Check** | `null_check` | Rejects missing required fields (`patient_id`, `birth_date`, `gender`, `result_value`, etc.) |
| 2 | **Duplicate Check** | `duplicate_check` | Rejects duplicate primary keys (`patient_id`, `lab_id`, `admission_id`) |
| 3 | **Schema & Type Check** | `schema_check` | Rejects non-numeric values in numeric columns (e.g., `"Hemoglobin 45"`), bad date formats, or invalid enum values (`gender not in [M, F]`) |
| 4 | **Row-Count Check** | `row_count_check` | Fails the entire batch (`EmptyBatchError`) when a staging file contains `0` rows |
| 5 | **Referential Integrity** | `referential_integrity` | Verifies every `patient_id` in `lab_results` and `admissions` exists in `curated.patients` |
| 6 | **Medical Range & Date Logic** | `range_check` | Enforces clinical bounds (Age `0–120`, Glucose `40–500`, Hemoglobin `5–22`, Heart Rate `30–220`, etc.) and cross-column rule `discharge_date >= admission_date` |

---

## 👥 Team Ownership & Engineering Matrix

| Engineer | Role | Key Deliverables |
| :---: | :--- | :--- |
| **E1** | **Ingestion & Cloud Storage Lead** | Azure ADLS Gen2 (`raw/`, `staging/`, `curated/`, `quarantine/`), Synthea datasets, `src/ingestion/*`, Fault Injector, `config/schemas.json` |
| **E2** | **Centralized DQ Engine & Data Warehouse Lead** | `src/dq_engine/*`, `config/dq_rules.yaml`, PostgreSQL DDL (`sql/init_schemas.sql`), Pytest suite (`tests/`), GitHub Actions CI |
| **E3** | **Airflow Orchestration & Docker Lead** | `docker-compose.yml`, 4 Airflow DAGs (`dags/`), Retries & Failure Callbacks, `scripts/verify_stack.ps1`, Failure Recovery Walkthrough |
| **E4** | **Observability & Alerting Lead** | `src/observability/{metrics,alerting}.py`, Prometheus + Pushgateway + Grafana provisioning, Alert Rules, Live DQ Dashboard, Webhook Alerts |

---

## 📂 Repository Structure

```text
Data-Clinic/
├── .github/workflows/ci.yml              # GitHub Actions CI (live PostgreSQL 16 + pytest)
├── config/
│   ├── schemas.json                      # [E1] Expected schemas, types & ADLS path contract
│   └── dq_rules.yaml                     # [E2] Declarative config-driven rules for all 6 checks
├── dags/                                 # [E3] Apache Airflow DAGs
│   ├── common.py                         # Shared helpers, retries, callbacks & ingestion DAG factory
│   ├── dag_ingest_patients.py            # Source Pipeline #1 DAG
│   ├── dag_ingest_lab_results.py         # Source Pipeline #2 DAG
│   ├── dag_ingest_admissions.py          # Source Pipeline #3 DAG
│   └── dag_centralized_dq.py             # Centralized DQ DAG (patients -> labs & admissions)
├── data/
│   ├── raw/                              # [E1] Clean Synthea source CSVs (patients, lab_results, admissions)
│   └── staging_samples/                  # [E1] Sample normal & breach/empty staging datasets
├── docs/
│   ├── DOCUMENTATION.md                  # Full technical documentation & runbooks
│   ├── failure_recovery.md               # Failure-recovery demo guide
│   └── images/                           # Architecture & workflow diagrams
├── monitoring/                           # [E4] Prometheus & Grafana config-as-code
│   ├── prometheus/{prometheus,alert_rules}.yml
│   └── grafana/
│       ├── dashboards/                   # Auto-provisioned DQ Observability dashboard JSON
│       └── provisioning/                 # Auto-provisioned datasources, dashboards & alert rules
├── scripts/
│   ├── verify_stack.ps1                  # End-to-end health check script for Docker services & DB
│   └── trigger_batch.ps1                 # Batch trigger helper for Airflow
├── sql/
│   └── init_schemas.sql                  # [E2] Idempotent PostgreSQL DDL (curated, quarantine, audit + views)
├── src/
│   ├── ingestion/                        # [E1] ADLS client, fault injector & 3 source pipelines
│   ├── dq_engine/                        # [E2] Reader, 6 validators, router & threshold-gated runner
│   └── observability/                    # [E4] Prometheus Pushgateway metrics & Discord/Slack alerting
├── tests/                                # [E2 + E4] Unit & live PostgreSQL integration tests
├── docker-compose.yml                    # [E3 + E4] Unified platform stack on dq_network
├── .env.example                          # Environment variables template (NEVER commit .env!)
└── requirements.txt                      # Shared Python dependencies
```

---

## 🚀 Quick Start (Run Locally with Docker)

### Prerequisites
- **Docker Desktop** (running)
- **Python 3.12+** (for local CLI runs or running `pytest`)
- An **Azure ADLS Gen2** storage account *(or set `DQ_LOCAL_STORAGE_ROOT` for offline local testing)*

### 1. Clone & Configure Environment
```bash
git clone https://github.com/abrarma01/Data-Clinic.git
cd Data-Clinic
cp .env.example .env
```
Edit `.env` and fill in your credentials:
- `AZURE_STORAGE_CONNECTION_STRING` — Azure ADLS Gen2 connection string
- `ADLS_CONTAINER` — Your ADLS Gen2 container name (e.g., `dataclinc-datalake`)
- `ALERT_WEBHOOK_URL` — Discord or Slack webhook URL for failure alerts

### 2. Launch the Entire Stack
```bash
docker compose up -d --build
```
*(First startup takes ~2 minutes to initialize Airflow and automatically execute `sql/init_schemas.sql` on `postgres-dw`.)*

### 3. Verify All Services & Database Schemas
```powershell
.\scripts\verify_stack.ps1
```

### 4. Access the Platform UIs

| Service | URL | Default Credentials |
| :--- | :--- | :--- |
| **Apache Airflow UI** | `http://localhost:8080` | `airflow` / `airflow` |
| **Grafana Dashboards** | `http://localhost:3000` *(or `:3001`)* | `admin` / `admin` |
| **Prometheus Server** | `http://localhost:9090` | — |
| **Prometheus Pushgateway** | `http://localhost:9091` | — |
| **PostgreSQL DW (External)** | `localhost:5433` (DB: `healthcare_dq`) | `dq_user` / `dq_pass` |

---

## 🧪 Running Tests & Pipelines via CLI

### Run Automated Test Suite
```bash
pip install -r requirements.txt
pytest -v
```
*(Every push and pull request automatically runs this suite against a live PostgreSQL 16 service container via [GitHub Actions](.github/workflows/ci.yml).)*

### Run Ingestion Pipelines Manually (E1)
```bash
python -m src.ingestion.patients_pipeline --batch-id batch_demo_001 --scenario normal
python -m src.ingestion.lab_results_pipeline --batch-id batch_demo_001 --scenario normal
python -m src.ingestion.admissions_pipeline --batch-id batch_demo_001 --scenario normal

# Trigger a deliberate threshold breach (>25% bad rows) or empty file (0 rows)
python -m src.ingestion.lab_results_pipeline --batch-id batch_breach_001 --scenario breach
python -m src.ingestion.admissions_pipeline --batch-id batch_empty_001 --scenario empty
```

---

## 📊 Observability Metrics & Alerts

The platform exports **9 standardized Prometheus metrics** via Pushgateway (`job="centralized_dq"` and `job="source_ingestion"`):

- `pipeline_status{pipeline, stage}` (`1 = SUCCESS`, `0 = FAILED`)
- `pipeline_processed_rows{pipeline, stage}`
- `pipeline_valid_rows{pipeline}` & `pipeline_rejected_rows{pipeline}`
- `pipeline_rejection_rate{pipeline}` & `pipeline_quality_score{pipeline}`
- `pipeline_duration_seconds{pipeline, stage}`
- `pipeline_retry_count{pipeline}`
- `dq_check_failures_total{pipeline, rule_name}`

Combined with live PostgreSQL views (`quarantine.v_recent_rejections`, `quarantine.v_rejections_by_rule`, `audit.v_latest_run_per_source`, `audit.v_pipeline_health_summary`), Grafana gives engineers instant root-cause visibility down to the exact offending JSON row payload.

---

## 📚 Documentation

- 📘 **[Full Technical Documentation](docs/DOCUMENTATION.md)** — Detailed architecture, data dictionary, fault injection matrix, YAML extensibility guide (add a 4th pipeline in 2 minutes), SQL schema reference, Airflow DAG design, failure-recovery runbook, and troubleshooting.
- 🛠️ **[Failure Recovery Walkthrough](docs/failure_recovery.md)** — Step-by-step live failure & recovery demonstration script.

---

## 📜 License & Academic Context

Developed as a 4-Engineer Data Engineering Capstone Project simulating an enterprise Healthcare Cloud Data Quality & Pipeline Observability Platform.
