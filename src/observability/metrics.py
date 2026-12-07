"""
src/observability/metrics.py  [Owner: E4]
-----------------------------------------
Shared Prometheus Pushgateway metrics library auto-called by:
  - E2 (src/dq_engine/runner.py)      -> push_dq_metrics(result, retry_count=0)
  - E1 (src/ingestion/base_pipeline)  -> push_ingestion_metrics(summary)

Metrics exposed (100% matched to monitoring/prometheus/alert_rules.yml & Grafana):
  - pipeline_status{pipeline, stage}             (1 = SUCCESS, 0 = FAILED)
  - pipeline_processed_rows{pipeline, stage}     (total records processed)
  - pipeline_valid_rows{pipeline}                (records passing validation)
  - pipeline_rejected_rows{pipeline}             (records isolated to Quarantine)
  - pipeline_rejection_rate{pipeline}            (0..100 %)
  - pipeline_quality_score{pipeline}             (100 - rejection_rate, 0..100 %)
  - pipeline_duration_seconds{pipeline, stage}   (execution duration)
  - pipeline_retry_count{pipeline}               (Airflow retry count, default 0)
  - dq_check_failures_total{pipeline, rule_name} (failure count per DQ check rule)

Env var:
  PUSHGATEWAY_URL (default: http://pushgateway:9091 inside Docker,
                   use http://localhost:9091 when running locally on Windows)
"""

from __future__ import annotations

import argparse
import logging
import os
from typing import Dict, Optional

from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

logger = logging.getLogger("observability.metrics")

DEFAULT_PUSHGATEWAY_URL = "http://pushgateway:9091"


def get_pushgateway_url(override: Optional[str] = None) -> str:
    return override or os.getenv("PUSHGATEWAY_URL", DEFAULT_PUSHGATEWAY_URL)


def push_dq_metrics(
    result: Dict,
    retry_count: int = 0,
    gateway_url: Optional[str] = None,
) -> Dict:
    """
    Push Centralized DQ Pipeline metrics to Prometheus Pushgateway.
    Auto-called by E2's `src/dq_engine/runner.py` after every run (SUCCESS or FAILED).
    """
    pipeline = str(result.get("source_pipeline", "unknown"))
    status_str = str(result.get("status", "FAILED")).upper()
    status_val = 1.0 if status_str.startswith("SUCCESS") else 0.0

    total_rows = int(result.get("total_records", result.get("records_processed", 0)) or 0)
    valid_rows = int(result.get("valid_records", result.get("records_valid", 0)) or 0)
    rejected_rows = int(result.get("rejected_records", result.get("records_rejected", 0)) or 0)

    if "rejection_rate_pct" in result and result["rejection_rate_pct"] is not None:
        rejection_pct = float(result["rejection_rate_pct"])
    elif total_rows > 0:
        rejection_pct = round((rejected_rows / total_rows) * 100.0, 2)
    else:
        rejection_pct = 0.0

    if total_rows == 0:
        rejection_pct = 0.0
    quality_score = round(max(0.0, 100.0 - rejection_pct), 2) if total_rows > 0 else 0.0
    duration_sec = float(result.get("duration_seconds") or 0.0)
    errors_by_rule = result.get("errors_by_rule") or result.get("rule_failure_counts") or {}

    registry = CollectorRegistry()

    g_status = Gauge("pipeline_status", "Pipeline status (1=SUCCESS, 0=FAILED)", ["pipeline", "stage"], registry=registry)
    g_proc = Gauge("pipeline_processed_rows", "Total rows processed by pipeline", ["pipeline", "stage"], registry=registry)
    g_valid = Gauge("pipeline_valid_rows", "Rows passing validation (not necessarily promoted)", ["pipeline"], registry=registry)
    g_rej = Gauge("pipeline_rejected_rows", "Rows failing validation", ["pipeline"], registry=registry)
    g_rate = Gauge("pipeline_rejection_rate", "Rejection rate percentage (0-100)", ["pipeline"], registry=registry)
    g_score = Gauge("pipeline_quality_score", "Data quality score percentage (0-100)", ["pipeline"], registry=registry)
    g_dur = Gauge("pipeline_duration_seconds", "Pipeline execution duration in seconds", ["pipeline", "stage"], registry=registry)
    g_retry = Gauge("pipeline_retry_count", "Number of Airflow retries on this task", ["pipeline"], registry=registry)
    g_rules = Gauge("dq_check_failures_total", "Failed records per DQ rule", ["pipeline", "rule_name"], registry=registry)

    g_status.labels(pipeline=pipeline, stage="dq").set(status_val)
    g_proc.labels(pipeline=pipeline, stage="dq").set(total_rows)
    g_valid.labels(pipeline=pipeline).set(valid_rows)
    g_rej.labels(pipeline=pipeline).set(rejected_rows)
    g_rate.labels(pipeline=pipeline).set(rejection_pct)
    g_score.labels(pipeline=pipeline).set(quality_score)
    g_dur.labels(pipeline=pipeline, stage="dq").set(duration_sec)
    g_retry.labels(pipeline=pipeline).set(int(retry_count))

    for rule_name, count in errors_by_rule.items():
        g_rules.labels(pipeline=pipeline, rule_name=str(rule_name)).set(int(count or 0))

    url = get_pushgateway_url(gateway_url)
    push_to_gateway(
        gateway=url,
        job="centralized_dq",
        grouping_key={"pipeline": pipeline, "stage": "dq"},
        registry=registry,
    )
    logger.info(
        "[Metrics] Pushed DQ metrics -> %s | pipeline=%s status=%s processed=%d rejected=%d (%.2f%%) score=%.2f%%",
        url, pipeline, status_str, total_rows, rejected_rows, rejection_pct, quality_score,
    )
    return {
        "pipeline": pipeline,
        "status": status_val,
        "processed_rows": total_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "rejection_rate_pct": rejection_pct,
        "quality_score_pct": quality_score,
        "duration_seconds": duration_sec,
        "retry_count": int(retry_count),
    }


def push_ingestion_metrics(
    summary: Dict,
    gateway_url: Optional[str] = None,
) -> Dict:
    """
    Push Source Ingestion Pipeline metrics to Prometheus Pushgateway.
    Auto-called by E1's `src/ingestion/base_pipeline.py`.
    """
    pipeline = str(summary.get("source_pipeline", "unknown"))
    status_val = 1.0 if str(summary.get("status", "SUCCESS")).upper() == "SUCCESS" else 0.0
    staging_rows = int(summary.get("staging_rows", 0) or 0)
    duration_sec = float(summary.get("duration_seconds", 0.0) or 0.0)

    registry = CollectorRegistry()
    g_status = Gauge("pipeline_status", "Pipeline status (1=SUCCESS, 0=FAILED)", ["pipeline", "stage"], registry=registry)
    g_proc = Gauge("pipeline_processed_rows", "Total rows processed by pipeline", ["pipeline", "stage"], registry=registry)
    g_dur = Gauge("pipeline_duration_seconds", "Pipeline execution duration in seconds", ["pipeline", "stage"], registry=registry)

    g_status.labels(pipeline=pipeline, stage="ingestion").set(status_val)
    g_proc.labels(pipeline=pipeline, stage="ingestion").set(staging_rows)
    g_dur.labels(pipeline=pipeline, stage="ingestion").set(duration_sec)

    url = get_pushgateway_url(gateway_url)
    push_to_gateway(
        gateway=url,
        job="source_ingestion",
        grouping_key={"pipeline": pipeline, "stage": "ingestion"},
        registry=registry,
    )
    logger.info("[Metrics] Pushed Ingestion metrics -> %s | pipeline=%s rows=%d", url, pipeline, staging_rows)
    return {"pipeline": pipeline, "stage": "ingestion", "status": status_val, "rows": staging_rows}


def main() -> None:
    """Quick CLI to push realistic sample metrics for all 3 pipelines to local Pushgateway."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    parser = argparse.ArgumentParser(description="Push sample DQ metrics to Prometheus Pushgateway")
    parser.add_argument("--gateway", default=os.getenv("PUSHGATEWAY_URL", "http://localhost:9091"))
    parser.add_argument("--scenario", default="normal", choices=("normal", "breach", "empty"))
    args = parser.parse_args()

    if args.scenario == "normal":
        samples = [
            {
                "source_pipeline": "patients", "status": "SUCCESS",
                "total_records": 1012, "valid_records": 932, "rejected_records": 80,
                "rejection_rate_pct": 7.91, "duration_seconds": 0.052,
                "errors_by_rule": {"null_check": 36, "schema_check": 16, "range_check": 16, "duplicate_check": 12, "referential_integrity": 0, "row_count_check": 0},
            },
            {
                "source_pipeline": "lab_results", "status": "SUCCESS",
                "total_records": 3000, "valid_records": 2483, "rejected_records": 517,
                "rejection_rate_pct": 17.23, "duration_seconds": 0.068,
                "errors_by_rule": {"null_check": 42, "schema_check": 42, "range_check": 72, "duplicate_check": 0, "referential_integrity": 361, "row_count_check": 0},
            },
            {
                "source_pipeline": "admissions", "status": "SUCCESS",
                "total_records": 1524, "valid_records": 1205, "rejected_records": 319,
                "rejection_rate_pct": 20.93, "duration_seconds": 0.049,
                "errors_by_rule": {"null_check": 0, "schema_check": 0, "range_check": 60, "duplicate_check": 24, "referential_integrity": 235, "row_count_check": 0},
            },
        ]
        for s in samples:
            push_dq_metrics(s, retry_count=0, gateway_url=args.gateway)
    elif args.scenario == "breach":
        push_dq_metrics(
            {
                "source_pipeline": "lab_results", "status": "FAILED",
                "total_records": 3000, "valid_records": 1874, "rejected_records": 1126,
                "rejection_rate_pct": 37.53, "duration_seconds": 0.091,
                "errors_by_rule": {"null_check": 135, "schema_check": 180, "range_check": 270, "duplicate_check": 0, "referential_integrity": 541, "row_count_check": 0},
            },
            retry_count=2,
            gateway_url=args.gateway,
        )
    elif args.scenario == "empty":
        push_dq_metrics(
            {
                "source_pipeline": "admissions", "status": "FAILED",
                "total_records": 0, "valid_records": 0, "rejected_records": 0,
                "rejection_rate_pct": 0.0, "duration_seconds": 0.012,
                "errors_by_rule": {"null_check": 0, "schema_check": 0, "range_check": 0, "duplicate_check": 0, "referential_integrity": 0, "row_count_check": 1},
            },
            retry_count=2,
            gateway_url=args.gateway,
        )


if __name__ == "__main__":
    main()
