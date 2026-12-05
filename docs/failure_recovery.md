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

## Tested end-to-end on Azure (E1 ingestion -> E2 DQ)

1. Trigger the 3 ingestion DAGs with the SAME `batch_id` (e.g. `batch_20261205_breach_003`):
   patients = `normal`, admissions = `normal`, lab_results = `breach` (trigger lab_results LAST).
2. The last ingestion triggers `dag_centralized_dq` once (run id `dq__<batch_id>`).
3. `dq_lab_results` fails 3 times (rejection 37.5% > 25%), the other tasks succeed.
4. Fix: trigger `dag_ingest_lab_results` again with `scenario=normal` and the same `batch_id`
   (overwrites the bad staging file on ADLS).
5. Clear only the failed task: `airflow tasks clear dag_centralized_dq -t dq_lab_results --only-failed -y`
   (or Clear Task in the UI). It succeeds (rejection 17.2%).
6. Verify: `audit.pipeline_runs` shows 3 FAILED then SUCCESS; `count(*) = count(DISTINCT lab_id)` in `curated.lab_results`.

Note: use `breach` only on lab_results; on patients it exceeds the 15% limit too.
