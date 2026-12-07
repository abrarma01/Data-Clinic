"""Unit tests proving E4 observability hooks seamlessly into E1 & E2."""

from unittest.mock import patch

from src.observability.alerting import airflow_failure_callback, send_webhook_alert
from src.observability.metrics import push_dq_metrics, push_ingestion_metrics


def test_push_dq_metrics_compatible_with_e2_result_dict():
    e2_result = {
        "source_pipeline": "lab_results",
        "batch_id": "batch_20261204_normal_001",
        "status": "SUCCESS",
        "total_records": 3000,
        "valid_records": 2483,
        "rejected_records": 517,
        "rejection_rate_pct": 17.23,
        "duration_seconds": 0.065,
        "errors_by_rule": {
            "null_check": 42,
            "schema_check": 42,
            "range_check": 72,
            "duplicate_check": 0,
            "referential_integrity": 361,
            "row_count_check": 0,
        },
    }
    with patch("src.observability.metrics.push_to_gateway") as mock_push:
        out = push_dq_metrics(e2_result, retry_count=1, gateway_url="http://localhost:9091")
        assert mock_push.called
        assert out["status"] == 1.0
        assert out["rejection_rate_pct"] == 17.23
        assert out["quality_score_pct"] == 82.77
        assert out["retry_count"] == 1


def test_push_ingestion_metrics_compatible_with_e1_summary():
    e1_summary = {
        "source_pipeline": "patients",
        "stage": "ingestion",
        "status": "SUCCESS",
        "staging_rows": 1012,
        "duration_seconds": 0.11,
    }
    with patch("src.observability.metrics.push_to_gateway") as mock_push:
        out = push_ingestion_metrics(e1_summary, gateway_url="http://localhost:9091")
        assert mock_push.called
        assert out["rows"] == 1012


def test_airflow_failure_callback_formats_discord_embed():
    fake_context = {
        "dag_id": "dag_centralized_dq",
        "task_id": "validate_lab_results",
        "run_id": "manual__2026-12-04",
        "exception": RuntimeError("Rejection rate 37.53% exceeds 25%"),
    }
    with patch("src.observability.alerting.requests.post") as mock_post, patch.dict(
        "os.environ", {"ALERT_WEBHOOK_URL": "https://discord.com/api/webhooks/123/abc"}
    ):
        mock_post.return_value.status_code = 204
        airflow_failure_callback(fake_context)
        assert mock_post.called
        sent_json = mock_post.call_args.kwargs["json"]
        assert "embeds" in sent_json
        assert "dag_centralized_dq" in sent_json["embeds"][0]["title"]


def test_empty_batch_is_failed_and_quality_zero():
    with patch("src.observability.metrics.push_to_gateway"):
        out = push_dq_metrics({"source_pipeline":"admissions", "status":"FAILED", "total_records":0, "rejection_rate_pct":100})
        assert out["status"] == 0
        assert out["quality_score_pct"] == 0
        assert out["rejection_rate_pct"] == 0

def test_shared_metric_help_matches_across_stages():
    from prometheus_client import generate_latest
    with patch("src.observability.metrics.push_to_gateway") as push:
        push_ingestion_metrics({"source_pipeline":"patients", "status":"SUCCESS", "staging_rows":1})
        first = generate_latest(push.call_args.kwargs["registry"]).decode()
        push_dq_metrics({"source_pipeline":"patients", "status":"SUCCESS", "total_records":1})
        second = generate_latest(push.call_args.kwargs["registry"]).decode()
        for metric in ("pipeline_status", "pipeline_processed_rows", "pipeline_duration_seconds"):
            prefix = "# HELP " + metric + " "
            assert next(x for x in first.splitlines() if x.startswith(prefix)) == next(x for x in second.splitlines() if x.startswith(prefix))
