"""
CUSTOM NOTIFIER (alerting)
==========================

Callbacks let you run code when something happens to a task or a DAG run:

    on_failure_callback   on_success_callback   on_retry_callback
    on_execute_callback   on_skipped_callback

You can pass a plain function `def cb(context): ...` OR a *Notifier* object.
A Notifier is a reusable, templated, class-based callback - the same idea as
the official SlackNotifier / SmtpNotifier from the provider packages.

`PipelineAlertNotifier` here:
  1. renders a message (Jinja templating works: "{{ ti.task_id }}" ...)
  2. logs it loudly,
  3. stores it in audit.alerts in the warehouse (so you can query alert history),
  4. optionally POSTs it to a Slack incoming-webhook if the Airflow Variable
     `slack_webhook_url` exists (Admin > Variables). No Slack? No problem -
     steps 1-3 still happen.

It never raises: an alerting bug must not hide the original failure.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from airflow.sdk import BaseNotifier

log = logging.getLogger(__name__)


class PipelineAlertNotifier(BaseNotifier):
    template_fields = ("message", "severity")

    def __init__(self, message: str, severity: str = "error") -> None:
        super().__init__()
        self.message = message
        self.severity = severity

    def notify(self, context: Any) -> None:
        ti = context.get("ti") or context.get("task_instance")
        dag_run = context.get("dag_run")
        dag_id = getattr(dag_run, "dag_id", None) or getattr(ti, "dag_id", "unknown")
        run_id = getattr(dag_run, "run_id", None) or getattr(ti, "run_id", "unknown")
        task_id = getattr(ti, "task_id", None)
        exception = context.get("exception")

        text = f"[{self.severity.upper()}] {self.message}"
        if exception:
            text += f"\nException: {exception!r}"

        log.warning("=" * 70)
        log.warning("ALERT %s", text)
        log.warning("dag=%s run=%s task=%s", dag_id, run_id, task_id)
        log.warning("=" * 70)

        self._store(dag_id, run_id, task_id, text)
        self._send_slack(text)

    # ------------------------------------------------------------------
    def _store(self, dag_id: str, run_id: str, task_id: str | None, text: str) -> None:
        try:
            from include.elt_toolkit.config import AUDIT_SCHEMA
            from include.elt_toolkit.hooks.warehouse import WarehouseHook

            hook = WarehouseHook()
            hook.ensure_schemas()
            hook.run(
                f"INSERT INTO {AUDIT_SCHEMA}.alerts (dag_id, run_id, task_id, severity, message) "
                "VALUES (%s, %s, %s, %s, %s)",
                parameters=(dag_id, run_id, task_id, self.severity, text),
                autocommit=True,
            )
        except Exception:  # noqa: BLE001 - alerting must never raise
            log.exception("Could not store alert in audit.alerts")

    def _send_slack(self, text: str) -> None:
        try:
            from airflow.sdk import Variable

            url = Variable.get("slack_webhook_url", default=None)
            if not url:
                return
            import requests

            requests.post(url, data=json.dumps({"text": text}), timeout=10)
        except Exception:  # noqa: BLE001
            log.exception("Could not send Slack alert")


def task_failure_alert(context: Any) -> None:
    """Plain-function callback (the simplest possible form of a callback)."""
    PipelineAlertNotifier(
        message="Task {{ ti.task_id }} failed in DAG {{ ti.dag_id }} (try {{ ti.try_number }})",
    )(context)


async def deadline_missed_alert(context: dict | None = None, **kwargs: Any) -> None:
    """
    DEADLINE ALERT callback (Airflow 3.1+ replacement for the removed SLA feature).

    Wired with `DeadlineAlert(..., callback=AsyncCallback(deadline_missed_alert, kwargs={...}))`.
    It runs inside the TRIGGERER (that's why it's `async`) and receives a small
    context: {"dag_run": {...DAGRunResponse json...}, "deadline": {...}}.
    Check the triggerer logs (`astro dev logs --triggerer`) to see it fire.
    """
    import asyncio

    context = context or {}
    dag_run = context.get("dag_run", {}) or {}
    deadline = context.get("deadline", {}) or {}
    text = (
        f"[DEADLINE MISSED] {kwargs.get('message', 'DAG run is late')} | "
        f"dag={dag_run.get('dag_id')} run={dag_run.get('dag_run_id')} "
        f"state={dag_run.get('state')} deadline={deadline.get('deadline_time')}"
    )
    log.warning("=" * 70)
    log.warning(text)
    log.warning("=" * 70)

    def _store() -> None:
        notifier = PipelineAlertNotifier(message=text, severity="deadline")
        notifier._store(dag_run.get("dag_id", "unknown"), dag_run.get("dag_run_id", "unknown"), None, text)

    try:
        await asyncio.to_thread(_store)
    except Exception:  # noqa: BLE001
        log.exception("Could not store deadline alert")
