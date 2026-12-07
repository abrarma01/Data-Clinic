
"""
src/observability/alerting.py [Owner: E4 - used by E3 in Airflow DAGs]

Sends pipeline failure and threshold-breach notifications
to Discord or Slack via ALERT_WEBHOOK_URL.

Compatible with E3 Airflow failure callbacks.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Dict, Optional

import requests

logger = logging.getLogger("observability.alerting")


def send_webhook_alert(
    title: str,
    message: str,
    severity: str = "critical",
    details: Optional[Dict] = None,
    webhook_url: Optional[str] = None,
) -> bool:
    """
    Send formatted alert to Discord or Slack Webhook.
    """

    url = webhook_url or os.getenv("ALERT_WEBHOOK_URL")

    if not url or "YOUR_WEBHOOK_HERE" in url:
        logger.warning(
            "[Alert] ALERT_WEBHOOK_URL not configured "
            "- alert logged locally only: %s | %s",
            title,
            message,
        )
        return False

    ts = datetime.now(timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S UTC"
    )

    icon = (
        "🚨" if severity.lower() == "critical"
        else "⚠️" if severity.lower() == "warning"
        else "✅"
    )

    detail_lines = "\n".join(
        f"• **{k}:** `{v}`"
        for k, v in (details or {}).items()
    )

    full_text = (
        f"{icon} **{title}**\n"
        f"{message}\n"
        f"{detail_lines}\n"
        f"_Time: {ts}_"
    )

    if (
        "discord.com/api/webhooks" in url
        or "discordapp.com/api/webhooks" in url
    ):

        color_hex = (
            0xDC2626 if severity.lower() == "critical"
            else 0xF59E0B if severity.lower() == "warning"
            else 0x16A34A
        )

        payload = {
            "username": "DQ Platform Alert Bot",
            "embeds": [
                {
                    "title": f"{icon} {title}",
                    "description": f"{message}\n\n{detail_lines}",
                    "color": color_hex,
                    "footer": {
                        "text": (
                            f"Centralized Data Quality Platform | {ts}"
                        )
                    },
                }
            ],
        }

    else:
        # Slack / generic webhook format
        payload = {"text": full_text}

    try:
        resp = requests.post(
            url,
            json=payload,
            timeout=10,
        )

        resp.raise_for_status()

        logger.info(
            "[Alert] Sent %s alert successfully (HTTP %d): %s",
            severity,
            resp.status_code,
            title,
        )

        return True

    except Exception as exc:
        # Do not log the webhook URL or its secret token.
        logger.error(
            "[Alert] Failed to send webhook alert: %s (%s)",
            title,
            type(exc).__name__,
        )

        return False


def airflow_failure_callback(context: Dict) -> None:
    """
    Airflow on_failure_callback.

    Extracts task execution information and sends
    a failure notification after retries are exhausted.
    """

    ti = context.get("task_instance") or context.get("ti")

    dag_id = getattr(
        ti,
        "dag_id",
        context.get("dag_id", "unknown_dag"),
    )

    task_id = getattr(
        ti,
        "task_id",
        context.get("task_id", "unknown_task"),
    )

    run_id = context.get(
        "run_id",
        getattr(ti, "run_id", "unknown_run"),
    )

    try_number = getattr(ti, "try_number", 1)

    retry_count = max(0, int(try_number) - 1)

    exception = context.get(
        "exception",
        "Unknown failure",
    )

    send_webhook_alert(
        title=f"Airflow Task Failed: {dag_id}.{task_id}",
        message=(
            f"Task failed after **{retry_count} retries** "
            "and requires attention."
        ),
        severity="critical",
        details={
            "DAG": dag_id,
            "Task": task_id,
            "Run ID": run_id,
            "Retries Attempted": retry_count,
            "Error": str(exception)[:400],
        },
    )


def send_failure_alert(context: Dict) -> None:
    """
    Compatibility wrapper for Engineer 3 Airflow DAGs.

    Allows E3 to call send_failure_alert without
    changing the existing E4 callback implementation.
    """

    airflow_failure_callback(context)
