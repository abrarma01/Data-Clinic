# Data-Clinic
Data Clinic— Data quality &amp; pipeline observability platform for a healthcare  cloud provider: automated DQ checks on hospital data feeds, dead-letter handling,  Airflow orchestration, and real-time Prometheus/Grafana monitoring.

# Overview
Data-Clinic is a production-style data engineering platform simulating a healthcare 
cloud provider that stores and manages patient data on behalf of hospitals.

Every night, partner hospitals push patient, visit, and lab-result feeds to the 
platform.
DataClinic validates every batch against a data-quality framework 
(nulls, duplicates, schema, row counts, referential integrity, value ranges), 
routes bad records to a dead-letter table instead of failing silently, orchestrates 
runs with Airflow, and exposes pipeline health as Prometheus metrics with Grafana 
dashboards and alerting.


# Goal: 

data issues are caught by engineers — not reported by doctors staring at 
broken dashboards.


## Orchestration: Airflow + Docker Compose

Everything runs locally with one command. Services: Airflow 3 (API server, scheduler, DAG processor, worker, triggerer), Redis, an Airflow metadata Postgres, and `postgres-dw` (the warehouse holding the `curated`, `quarantine` and `audit` schemas, created from `sql/init_schemas.sql`).

### Quick start

```bash
cp .env.example .env          # then fill in the values
docker compose up airflow-init
docker compose up -d
```

- Airflow UI: http://localhost:8080 (user `airflow` / password `airflow`)
- Warehouse DB from the host: `localhost:5433` (db `healthcare_dq`, user `dq_user`)
- Local demo without Azure: set `DQ_LOCAL_STORAGE_ROOT` to a folder that mimics the container, e.g. `staging/<source>/batch_id=<id>/data.csv`.

### DAGs

| DAG | Role |
|---|---|
| `dag_ingest_patients`, `dag_ingest_lab_results`, `dag_ingest_admissions` | Raw -> Staging ingestion (E1 pipelines). Params: `scenario`, `batch_id`. The last source to finish triggers the DQ DAG for that batch. |
| `dag_centralized_dq` | Centralized DQ engine (E2). `dq_patients` runs first, then `dq_lab_results` and `dq_admissions` in parallel (referential integrity needs patients). Param: `batch_id`. |

To run the DQ DAG by hand: open `dag_centralized_dq` in the UI, press **Trigger** and enter a `batch_id`, e.g. `batch_20261126_normal_001`.

### Retries and alerting

Every task retries twice, 30 seconds apart. When the last retry fails, `on_failure_callback` calls `send_failure_alert` from the observability module, and DQ metrics are pushed with `push_dq_metrics`. Both calls are optional at import time, so the DAGs still load if the module is not deployed.

### Failure recovery

A batch whose rejection rate is above the allowed threshold makes the DQ task fail with `DataQualityThresholdExceededError`, after the retries. After the source file is fixed, the failed task is re-run with **Clear Task** in the UI, without re-running ingestion. Re-runs do not create duplicates (`lab_id` and the other keys are primary keys in `curated`). Full walkthrough: [docs/failure_recovery.md](docs/failure_recovery.md).
