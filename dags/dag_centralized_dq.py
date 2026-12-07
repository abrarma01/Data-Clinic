"""Airflow DAG: Centralized Data Quality (E2 engine).

Order is mandatory: patients first (fills curated.patients), then
lab_results & admissions in parallel (Referential Integrity needs patients).
Triggered automatically by the ingestion DAGs with conf={"batch_id": ...}.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

try:  # Airflow 3
    from airflow.sdk import DAG, Param
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow import DAG
    from airflow.models import Param
    from airflow.operators.python import PythonOperator

from common import DEFAULT_ARGS

log = logging.getLogger(__name__)


def _run_dq(source: str, **context):
    batch_id = (context["params"].get("batch_id") or "").strip()
    if not batch_id:
        raise ValueError("batch_id is required (trigger with conf {'batch_id': '...'})")

    from src.dq_engine.runner import run_dq_pipeline  # E2 contract
    # Raises DataQualityThresholdExceededError when rejection > 15% or file is empty
    result = run_dq_pipeline(source, batch_id)
    log.info("[%s] DQ result: %s", source, json.dumps(result, default=str))

    try:
        from src.observability.metrics import push_dq_metrics  # E4 contract
        push_dq_metrics(result)
    except Exception:  # noqa: BLE001 - metrics must not fail a healthy batch
        log.exception("push_dq_metrics failed (non-fatal)")


with DAG(
    dag_id="dag_centralized_dq",
    description="Airflow DAG: centralized DQ - patients -> (lab_results | admissions)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"batch_id": Param("", type="string")},
    tags=["dq", "centralized"],
) as dag:
    dq = {
        s: PythonOperator(task_id=f"dq_{s}", python_callable=_run_dq, op_kwargs={"source": s})
        for s in ("patients", "lab_results", "admissions")
    }
    dq["patients"] >> [dq["lab_results"], dq["admissions"]]
