"""
### 09 - Master orchestrator (controller DAG)

Two ways to chain DAGs exist in Airflow, and this project uses both:

1. **Data-aware (push)** - 02 -> 04 -> 05 are chained by *Assets*. Each DAG
   only knows what data it produces/consumes. Loose coupling.
2. **Controller DAG (pull)** - this DAG explicitly triggers 02, waits for it,
   and then waits until the asset chain (04 -> 05) has finished. Good when you
   need ONE place that says "the nightly pipeline succeeded at 02:47".

**Correlation id.** 04 and 05 are started by assets, so this DAG can't know
their run ids. Instead it passes `correlation_id = <this run_id>` in the conf
of 02. 02 puts it in its asset event `extra`, 04 forwards it in its own asset
event, and 05 writes one row per correlation id to `audit.dq_runs` with
status `success` or `failed`. The sensor waits for exactly that row, so it
never confuses an unrelated 05 run with ours and it fails fast when 05 fails.

```
check_connections ─► trigger_full_refresh ─► wait_for_data_quality ─► nightly_report
 (Hook.test_connection)   (TriggerDagRunOperator,   (@task.sensor polling the
                           wait_for_completion,      audit table, reschedule mode,
                           deferrable)               returns PokeReturnValue -> XCom)
```

| Concept | Where |
|---|---|
| Cron schedule (`0 2 * * *`, 02:00 every night) | `@dag(...)` |
| `TriggerDagRunOperator` (+ `conf`, `wait_for_completion`, `deferrable`) | `trigger_full_refresh` |
| `@task.sensor` + `PokeReturnValue` (a sensor that returns data) | `wait_for_data_quality` |
| Coordinating through a **state table** + correlation id | `audit.dq_runs` |
| Propagating metadata through asset event `extra` | 02 -> 04 -> 05 |
| `reset_dag_run=True`: a retry re-runs the same child run | `trigger_full_refresh` |
| Testing connections from a task | `check_connections` |
| `Label` on edges (documentation in the Graph view) | wiring |

Unpause it and it will run every night at 02:00 (UTC) - or just trigger it.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Label, PokeReturnValue, dag, task
from airflow.sdk.exceptions import AirflowFailException

from include.elt_toolkit.config import AUDIT_SCHEMA, MYSQL_CONN_ID
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook


@dag(
    dag_id="09_master_orchestrator",
    description="Nightly controller: trigger full load, wait for transform + DQ, report",
    schedule="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args(),
    tags=["09-orchestration", "trigger-dagrun", "sensor"],
    doc_md=__doc__,
)
def master_orchestrator():
    @task(retries=0)
    def check_connections() -> dict:
        results = {}
        for name, hook in {"mysql": MySqlHook(mysql_conn_id=MYSQL_CONN_ID), "postgres": WarehouseHook()}.items():
            ok, msg = hook.test_connection()
            results[name] = ok
            print(f"{name}: {'OK' if ok else 'FAILED'} - {msg}")
        if not all(results.values()):
            raise RuntimeError(f"Connection check failed: {results}")
        return results

    trigger_full_refresh = TriggerDagRunOperator(
        task_id="trigger_full_refresh",
        trigger_dag_id="02_el_full_refresh",
        # Same child run id on every retry. reset_dag_run=True CLEARS that run
        # and executes it again. (skip_when_already_exists would SKIP the task
        # on retry -> every downstream task skipped -> run marked green even
        # though 02 failed.)
        trigger_run_id="orchestrated__{{ run_id }}",
        reset_dag_run=True,
        conf={
            "chunk_size": 50_000,  # overrides DAG 02's params
            "correlation_id": "{{ run_id }}",  # conf is a templated field
        },
        wait_for_completion=True,
        poke_interval=20,
        deferrable=True,  # wait in the triggerer, not in a worker slot
        allowed_states=["success"],
        failed_states=["failed"],
    )

    @task.sensor(poke_interval=30, timeout=60 * 60, mode="reschedule")
    def wait_for_data_quality(dag_run=None) -> PokeReturnValue:
        """
        Wait for the 05 run that processed OUR data (matched by correlation id).
        05 writes its final status even when its hard gates fail, so a failure
        is detected on the next poke instead of after the 1-hour timeout.
        """
        # Accept our run_id (sent in conf) AND the deterministic child run id,
        # which 02 uses as its correlation id whenever the conf lacks one.
        ids = (dag_run.run_id, f"orchestrated__{dag_run.run_id}")
        hook = WarehouseHook()
        row = hook.get_first(
            f"""
            SELECT dq_dag_run_id, status, finished_at
            FROM {AUDIT_SCHEMA}.dq_runs
            WHERE correlation_id IN (%s, %s)
            ORDER BY finished_at DESC
            LIMIT 1
            """,
            parameters=ids,
        )
        if row is None:
            print(f"No data-quality result yet for correlation ids {ids}")
            return PokeReturnValue(is_done=False)

        dq_run_id, status, finished_at = row
        if status != "success":
            raise AirflowFailException(f"Data quality run {dq_run_id} finished with status={status}")

        total, passed = hook.get_first(
            f"SELECT COUNT(*), COUNT(*) FILTER (WHERE passed) FROM {AUDIT_SCHEMA}.data_quality_results "
            "WHERE dag_id = '05_data_quality' AND run_id = %s",
            parameters=(dq_run_id,),
        )
        print(f"DQ run {dq_run_id}: {passed}/{total} soft checks passed")
        return PokeReturnValue(
            is_done=True,
            xcom_value={"dq_run_id": dq_run_id, "checks": total, "passed": passed, "finished_at": str(finished_at)},
        )

    @task
    def nightly_report(dq: dict, dag_run=None) -> None:
        loads = WarehouseHook().get_records(
            f"""
            SELECT target_table, rows_loaded, loaded_at
            FROM {AUDIT_SCHEMA}.load_history
            WHERE loaded_at >= %s
            ORDER BY loaded_at
            """,
            parameters=(dag_run.start_date,),
        )
        print("=" * 60)
        print(f"NIGHTLY PIPELINE REPORT for run {dag_run.run_id}")
        print("=" * 60)
        for table, rows, at in loads:
            print(f"  loaded {table:<45} {rows:>10,}  at {at:%H:%M:%S}")
        print(f"  data quality: {dq['passed']}/{dq['checks']} soft checks passed")

    dq = wait_for_data_quality()
    check_connections() >> Label("sources reachable") >> trigger_full_refresh
    trigger_full_refresh >> Label("02 done; 04 + 05 run via assets") >> dq
    nightly_report(dq)


master_orchestrator()
