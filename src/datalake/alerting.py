"""Airflow failure / SLA-miss alerting.

Always logs a structured alert; if ALERT_WEBHOOK_URL is set (Slack, Discord or
Teams incoming webhook) the message is also posted there.
"""
from __future__ import annotations

import logging
import os

import requests

log = logging.getLogger("alerting")


def _send(text: str) -> None:
    log.error("ALERT: %s", text)
    url = os.getenv("ALERT_WEBHOOK_URL")
    if not url:
        return
    try:
        # "text" is understood by Slack / Teams, "content" by Discord
        requests.post(url, json={"text": text, "content": text}, timeout=10)
    except requests.RequestException as exc:  # an alert must never break the DAG
        log.warning("Could not deliver alert to webhook: %s", exc)


def on_failure(context) -> None:
    ti = context["task_instance"]
    _send(
        f":rotating_light: Task failed - dag={ti.dag_id} task={ti.task_id} "
        f"date={context.get('ds')} try={ti.try_number} log={ti.log_url}"
    )


def on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    _send(f":hourglass: SLA missed in dag={dag.dag_id}: {task_list}")
