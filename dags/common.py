"""Shared helpers for the 4 Airflow DAGs (E3).

Imports of E1/E2/E4 code are LAZY (inside functions) so a DAG still parses
in the Airflow UI even if a teammate's module is not merged yet.
"""
from __future__ import annotations

import importlib
import json
import logging
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import DAG, Param, Variable
    from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
except ImportError:  # Airflow 2.x
    from airflow import DAG
    from airflow.models import Param, Variable
    from airflow.operators.python import PythonOperator, ShortCircuitOperator
    from airflow.operators.trigger_dagrun import TriggerDagRunOperator

log = logging.getLogger(__name__)

SOURCES = ["patients", "lab_results", "admissions"]
DQ_DAG_ID = "dag_centralized_dq"
SCENARIOS = ["normal", "breach", "empty"]  # confirm with E1 which ones fault_injector supports


# ---------------------------------------------------------------- alerts / retries
def failure_callback(context):
    """Fires only after all retries are exhausted -> Slack/Discord/Webhook (E4)."""
    try:
        from src.observability.alerting import send_failure_alert
    except Exception as exc:  # noqa: BLE001
        log.error("alerting module unavailable (%s); failure not forwarded", exc)
        return
    try:
        send_failure_alert(context)
    except Exception:  # noqa: BLE001  - an alert error must never mask the real failure
        log.exception("send_failure_alert raised")


DEFAULT_ARGS = {
    "owner": "e3-airflow",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": failure_callback,
}


# ---------------------------------------------------------------- batch helpers
def resolve_batch(context) -> tuple[str, str]:
    """batch_id + scenario from run params (UI/CLI conf overrides defaults)."""
    params = context["params"]
    scenario = params.get("scenario", "normal")
    batch_id = (params.get("batch_id") or "").strip()
    if not batch_id:
        batch_id = f"batch_{context['ds_nodash']}_{scenario}_001"
    return batch_id, scenario


def _gate_key(batch_id: str, source: str) -> str:
    return f"ingested__{batch_id}__{source}"


# ---------------------------------------------------------------- ingestion DAG factory
def build_ingestion_dag(source: str) -> DAG:
    dag_id = f"dag_ingest_{source}"
    module = f"src.ingestion.{source}_pipeline"

    def _resolve(**context):
        batch_id, scenario = resolve_batch(context)
        log.info("[%s] batch_id=%s scenario=%s", source, batch_id, scenario)
        return batch_id  # XCom -> used by later tasks and by the DQ trigger

    def _ingest(ti, **context):
        batch_id, scenario = resolve_batch(context)
        run_ingestion = importlib.import_module(module).run_ingestion  # E1 contract
        result = run_ingestion(batch_id, scenario=scenario)
        log.info("[%s] result: %s", source, json.dumps(result, default=str))

    def _mark_ingested(**context):
        batch_id, _ = resolve_batch(context)
        Variable.set(_gate_key(batch_id, source), "done")

    def _all_sources_ready(**context) -> bool:
        """True only for the LAST source to finish -> DQ runs once per batch."""
        batch_id, _ = resolve_batch(context)
        missing = [s for s in SOURCES
                   if Variable.get(_gate_key(batch_id, s), default=None) != "done"]
        if missing:
            log.info("Waiting for %s before DQ (%s)", missing, batch_id)
        return not missing

    with DAG(
        dag_id=dag_id,
        description=f"Airflow DAG: Raw -> Staging ingestion for {source} (E1 pipeline)",
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 12, 1),
        schedule=None,          # triggered per batch (UI or scripts/trigger_batch.ps1)
        catchup=False,
        max_active_runs=1,
        params={
            "scenario": Param("normal", enum=SCENARIOS),
            "batch_id": Param("", type="string", description="empty = auto"),
        },
        tags=["ingestion", source],
    ) as dag:
        resolve = PythonOperator(task_id="resolve_batch", python_callable=_resolve)
        ingest = PythonOperator(task_id="run_ingestion", python_callable=_ingest)
        mark = PythonOperator(task_id="mark_ingested", python_callable=_mark_ingested)
        gate = ShortCircuitOperator(task_id="all_sources_ready", python_callable=_all_sources_ready)
        trigger_dq = TriggerDagRunOperator(
            task_id="trigger_dq",
            trigger_dag_id=DQ_DAG_ID,
            trigger_run_id="dq__{{ ti.xcom_pull(task_ids='resolve_batch') }}",
            conf={"batch_id": "{{ ti.xcom_pull(task_ids='resolve_batch') }}"},
            skip_when_already_exists=True,
        )
        resolve >> ingest >> mark >> gate >> trigger_dq
    return dag
