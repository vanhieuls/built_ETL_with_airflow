"""
Shared `default_args`.

default_args are applied to EVERY task of a DAG unless the task overrides the
argument. They are the right place for owner, retries, retry policy and
failure callbacks.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from include.elt_toolkit.config import OWNER
from include.elt_toolkit.notifiers import task_failure_alert


def default_args(**overrides: Any) -> dict[str, Any]:
    args: dict[str, Any] = {
        "owner": OWNER,
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        # Fire our notifier whenever a task FINALLY fails (after its retries).
        "on_failure_callback": task_failure_alert,
    }
    args.update(overrides)
    return args
