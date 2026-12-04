# Failure Recovery Walkthrough (E3 + E1)

Goal: deliberate failure -> Retries -> Failed -> Alert -> fix data -> Clear/Rerun -> Success.

## 0. Prerequisites
- `docker compose up -d` and all services healthy; Airflow UI at http://localhost:8080 (admin/admin).
- Healthy baseline: `.\scripts\trigger_batch.ps1` -> all 4 DAGs green, rows in `curated.*`.

## 1. Inject the failure
```powershell
.\scripts\trigger_batch.ps1 -BatchId batch_20261204_breach_002 -Labs breach
```
Labs staging now has >25% bad rows (rejection gate is 15%).

## 2. What you should see
1. `dag_ingest_*` succeed; the last one triggers `dag_centralized_dq` (run id `dq__<batch_id>`).
2. `dq_patients` succeeds. `dq_lab_results` raises `DataQualityThresholdExceededError`.
3. Task goes to **up_for_retry** twice (30 s apart), then **failed**.
4. `on_failure_callback` -> alert arrives (Slack/Discord/Webhook) and Grafana shows the failed run.
5. `dq_admissions` still succeeds (independent of labs).

## 3. Fix
E1 re-uploads a clean Labs file to `staging/lab_results/batch_id=<same id>/data.csv`
(re-run the ingestion with `scenario=normal` for the same batch_id).

## 4. Recover
Airflow UI -> `dag_centralized_dq` -> run `dq__<batch_id>` -> select `dq_lab_results` ->
**Clear** (with downstream). Task re-runs and turns green.

## 5. Verify (E2)
- No duplicate rows in `curated.lab_results` for that batch.
- `audit.pipeline_runs` shows the final success.
- Alert marked Resolved; Grafana updated.

## Empty-file scenario
`.\scripts\trigger_batch.ps1 -BatchId batch_20261204_empty_003 -Admissions empty`
-> `dq_admissions` fails on Row-Count (0 rows) -> same recovery steps.
