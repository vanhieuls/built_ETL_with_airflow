"""
### 08 - Reliability: retries, timeouts, callbacks, deadlines & trigger rules

A playground. Pick a **failure_mode** in the trigger form and watch how
Airflow reacts.

| failure_mode | What happens | Concept |
|---|---|---|
| `none` | everything succeeds | `on_success_callback` (DAG level) |
| `flaky` | `call_flaky_api` fails randomly, retried with backoff | `retries`, `retry_exponential_backoff`, `on_retry_callback` |
| `hard_fail` | `validate_payload` fails **without** retrying | `AirflowFailException` |
| `skip` | `validate_payload` is skipped, downstream too | `AirflowSkipException` |
| `timeout` | `slow_transformation` is killed after 10 s | `execution_timeout` |
| `late` | the run sleeps past its **deadline** (Airflow 3 replacement for SLAs) | `DeadlineAlert` -> triggerer callback |

```
call_flaky_api ─► validate_payload ─► slow_transformation ─► publish
                                                               │
         cleanup (trigger_rule=all_done: ALWAYS runs) ◄────────┤
         watcher (trigger_rule=one_failed: makes the run FAIL if anything failed)
```

| Concept | Where |
|---|---|
| Notifier as task/DAG callback | `PipelineAlertNotifier` (`include/elt_toolkit/notifiers.py`) |
| Alerts persisted in `audit.alerts` (+ Slack if Variable `slack_webhook_url`) | notifier |
| **Deadline Alerts** (SLA replacement) | `deadline=DeadlineAlert(...)` |
| `dagrun_timeout` | `@dag(...)` |
| Trigger rules `all_done` / `one_failed` + **watcher pattern** | `cleanup`, `watcher` |
| Idempotent write keyed by `run_id` | `publish` |

Why the watcher? A DAG run's final state is decided by its **leaf** tasks.
`cleanup` (all_done) succeeds even when an upstream failed, which would make
the run look green. The watcher fails whenever any upstream failed, so the
run state stays truthful.
"""

from __future__ import annotations

import random
import time
from datetime import datetime, timedelta

from airflow.sdk import Param, TriggerRule, dag, task
from airflow.sdk.definitions.deadline import AsyncCallback, DeadlineAlert, DeadlineReference
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from include.elt_toolkit.config import AUDIT_SCHEMA
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook
from include.elt_toolkit.notifiers import PipelineAlertNotifier, deadline_missed_alert

# Task processes are FORKED from a long-lived worker and inherit its random
# state -> every run would draw the SAME 'random' numbers. SystemRandom reads
# from the OS entropy pool, so each task really gets fresh randomness.
rng = random.SystemRandom()



def log_retry(context) -> None:
    """Plain-function on_retry_callback."""
    ti = context["ti"]
    print(f"!!! {ti.task_id} failed on try {ti.try_number}; Airflow will retry. Error: {context.get('exception')!r}")


@dag(
    dag_id="08_reliability_and_alerting",
    description="Retries, timeouts, callbacks, deadline alerts, trigger rules",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args(),
    dagrun_timeout=timedelta(minutes=30),
    params={
        "failure_mode": Param(
            "flaky",
            type="string",
            enum=["none", "flaky", "hard_fail", "skip", "timeout", "late"],
            description="Which failure to simulate",
        ),
        "flaky_failure_rate": Param(0.6, type="number", minimum=0, maximum=1),
    },
    # DAG-level callbacks run once per DAG run (in the dag-processor).
    on_success_callback=PipelineAlertNotifier(
        message="DAG {{ dag.dag_id }} run {{ run_id }} succeeded", severity="info"
    ),
    on_failure_callback=PipelineAlertNotifier(
        message="DAG {{ dag.dag_id }} run {{ run_id }} FAILED", severity="critical"
    ),
    # DEADLINE ALERT: "this run must finish within 2 minutes of being queued".
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=2),
        callback=AsyncCallback(deadline_missed_alert, kwargs={"message": "08 should finish within 2 minutes"}),
    ),
    tags=["08-reliability", "retries", "callbacks", "deadline", "trigger-rules"],
    doc_md=__doc__,
)
def reliability_and_alerting():
    @task(
        retries=5,
        retry_delay=timedelta(seconds=5),
        retry_exponential_backoff=True,  # 5s, 10s, 20s, 40s... capped below
        max_retry_delay=timedelta(seconds=30),
        on_retry_callback=log_retry,
    )
    def call_flaky_api(params: dict | None = None, ti=None) -> dict:
        draw = rng.random()
        print(f"mode={params['failure_mode']} rate={params['flaky_failure_rate']} draw={draw:.3f}")
        if params["failure_mode"] == "flaky" and draw < params["flaky_failure_rate"]:
            raise ConnectionError(f"Simulated network glitch (try {ti.try_number})")
        return {"status": "ok", "records": rng.randint(100, 1000)}

    @task
    def validate_payload(payload: dict, params: dict | None = None) -> dict:
        mode = params["failure_mode"]
        if mode == "hard_fail":
            # Retrying cannot fix bad data -> fail immediately, ignore retries.
            raise AirflowFailException("Payload schema is invalid - no point in retrying")
        if mode == "skip":
            raise AirflowSkipException("Nothing to do today")
        if mode == "late":
            # No execution_timeout here: the task succeeds, but the RUN is late
            # -> the DeadlineAlert callback fires in the triggerer.
            print("Sleeping 150 s, past the 2-minute deadline...")
            time.sleep(150)
        return payload

    @task(execution_timeout=timedelta(seconds=10))
    def slow_transformation(payload: dict, params: dict | None = None) -> dict:
        seconds = 60 if params["failure_mode"] == "timeout" else 2
        for i in range(seconds):
            time.sleep(1)
            if i % 5 == 0:
                print(f"working... {i}s")
        return {**payload, "transformed": True}

    @task
    def publish(payload: dict, run_id=None) -> None:
        # Idempotent: keyed by run_id, so a retry/clear never duplicates rows.
        hook = WarehouseHook()
        hook.ensure_schemas()
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:  # both statements in ONE transaction
                cur.execute(
                    f"DELETE FROM {AUDIT_SCHEMA}.load_history WHERE run_id = %s AND task_id = 'publish'",
                    (run_id,),
                )
                cur.execute(
                    f"INSERT INTO {AUDIT_SCHEMA}.load_history"
                    " (dag_id, run_id, task_id, target_table, load_mode, rows_loaded)"
                    " VALUES ('08_reliability_and_alerting', %s, 'publish', 'n/a', 'demo', %s)",
                    (run_id, payload["records"]),
                )
            conn.commit()
        finally:
            conn.close()
        print("published", payload)

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def cleanup() -> None:
        print("Cleanup runs no matter what happened upstream (success, failed or skipped).")

    @task(trigger_rule=TriggerRule.ONE_FAILED, retries=0)
    def watcher() -> None:
        raise AirflowFailException("An upstream task failed - failing the DAG run on purpose.")

    payload = call_flaky_api()
    validated = validate_payload(payload)
    transformed = slow_transformation(validated)
    published = publish(transformed)

    all_tasks = [payload, validated, transformed, published]
    all_tasks >> cleanup()
    all_tasks >> watcher()


reliability_and_alerting()
