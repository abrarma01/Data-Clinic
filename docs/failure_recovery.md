# Failure Recovery Walkthrough

Goal: deliberate failure -> retries -> failed -> alert -> fix the data -> Clear Task -> success.

## 0. Prerequisites
- `docker compose up -d`, all services healthy, Airflow UI at http://localhost:8080.
- Baseline: trigger `dag_centralized_dq` with `batch_id` = `batch_20261126_normal_001`; all three tasks go green.

## 1. Inject the failure
Trigger `dag_centralized_dq` with `batch_id` = `batch_20261126_breach_002`.
The labs file of that batch has 37.5% rejected records; the allowed maximum for `lab_results` is 25%.

## 2. Expected behaviour
1. `dq_patients` and `dq_admissions` succeed.
2. `dq_lab_results` raises `DataQualityThresholdExceededError`, is retried twice (30 s apart), then ends as **failed** (3 tries in the logs).
3. `audit.pipeline_runs` has three `FAILED` rows for that batch.
4. After the last retry `on_failure_callback` sends the alert (needs the observability module from E4).

## 3. Fix the data
Replace `staging/lab_results/batch_id=<batch_id>/data.csv` with a clean file (in the local demo: copy the file from `batch_20261126_normal_001`).

## 4. Recover
Airflow UI -> `dag_centralized_dq` -> failed run -> task `dq_lab_results` -> **Clear Task**.
(CLI alternative: `docker compose exec airflow-scheduler airflow tasks clear dag_centralized_dq -t dq_lab_results -y`)
Only the failed task re-runs; ingestion is not repeated.

## 5. Verify
- `audit.pipeline_runs`: a final `SUCCESS` row for the same batch (rejection rate back to about 17%).
- `curated.lab_results`: `count(*)` equals `count(DISTINCT lab_id)` (no duplicates; `lab_id` is the primary key).

## Empty-file scenario
Trigger with `batch_id` = `batch_20261126_empty_003`; `dq_admissions` fails on the row-count rule. Same recovery steps.
