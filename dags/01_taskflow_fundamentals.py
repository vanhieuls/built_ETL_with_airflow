"""
### 01 - TaskFlow fundamentals

**Goal:** learn the building blocks every other DAG uses.

| Concept | Where |
|---|---|
| `@dag` / `@task` decorators (TaskFlow API) | whole file |
| Classic operator mixed with TaskFlow | `say_hello` (BashOperator) |
| Jinja templating + built-in macros | `say_hello.bash_command` |
| XCom via return values (implicit push/pull) | `list_source_tables` -> `count_rows` |
| `multiple_outputs=True` (one XCom per dict key) | `summarize` |
| Pull XCom explicitly from Jinja | `pull_xcom_with_jinja` |
| `@task.bash` (bash command built in Python) | `report` |
| Runtime context (`ti`, `dag_run`, `params`...) | `inspect_context` |
| Params -> "Trigger DAG w/ config" form | `params=` |
| Variables (JSON) from Python and from Jinja | `read_variable`, `say_hello` |
| Dependencies: `>>` and `chain()` | bottom of the DAG |

Trigger it manually from the UI and open each task's **Logs** and **XCom** tabs.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, Variable, chain, dag, get_current_context, task

from include.elt_toolkit.config import MYSQL_CONN_ID
from include.elt_toolkit.defaults import default_args


@dag(
    dag_id="01_taskflow_fundamentals",
    description="TaskFlow API, XComs, templating, params, variables",
    schedule=None,  # manual only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args(retries=1),
    params={
        "greeting": Param("Hello Airflow", type="string", description="Printed by the first task"),
        "big_table_threshold": Param(
            100_000, type="integer", minimum=0, description="Tables above this row count are flagged as 'big'"
        ),
    },
    tags=["01-basics", "taskflow", "xcom"],
    doc_md=__doc__,
)
def taskflow_fundamentals():
    # ------------------------------------------------------------------
    # 1) A CLASSIC operator. bash_command is a *templated field*: everything
    #    between {{ }} is rendered by Jinja right before the task runs.
    # ------------------------------------------------------------------
    say_hello = BashOperator(
        task_id="say_hello",
        bash_command=(
            'echo "{{ params.greeting }}!"; '
            'echo "run_id      = {{ run_id }}"; '
            'echo "logical_date= {{ logical_date }}"; '
            'echo "ds          = {{ ds }}   (YYYY-MM-DD of logical_date)"; '
            'echo "dag owner   = {{ dag.owner }}"; '
            "echo \"chunk_size  = {{ var.json.get('olist_elt_config', {}).get('chunk_size', 'variable not set') }}\""
        ),
    )

    # ------------------------------------------------------------------
    # 2) TaskFlow tasks: plain Python functions. The RETURN value is pushed
    #    to XCom automatically, and passing it to another task creates both
    #    the dependency AND the XCom pull.
    # ------------------------------------------------------------------
    @task
    def list_source_tables() -> list[str]:
        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        rows = hook.get_records(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = DATABASE() ORDER BY table_name"
        )
        tables = [r[0] for r in rows]
        print(f"Found {len(tables)} tables in MySQL: {tables}")
        return tables

    @task
    def count_rows(tables: list[str]) -> dict[str, int]:
        hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
        counts = {t: int(hook.get_first(f"SELECT COUNT(*) FROM `{t}`")[0]) for t in tables}
        for t, c in counts.items():
            print(f"{t:<40} {c:>10,}")
        return counts

    # multiple_outputs=True -> each dict key becomes its own XCom entry, so a
    # downstream task can depend on just summary["total_rows"].
    @task(multiple_outputs=True)
    def summarize(counts: dict[str, int], params: dict | None = None) -> dict:
        threshold = params["big_table_threshold"]  # params injected by name
        biggest = max(counts, key=counts.get)
        return {
            "total_rows": sum(counts.values()),
            "biggest_table": biggest,
            "big_tables": [t for t, c in counts.items() if c > threshold],
        }

    # @task.bash: the Python function RETURNS a bash command string.
    @task.bash
    def report(total_rows: int, biggest_table: str) -> str:
        return f'echo "MySQL olist holds {total_rows:,} rows. Biggest table: {biggest_table}"'

    # Classic way to pull an XCom: Jinja + ti.xcom_pull
    pull_xcom_with_jinja = BashOperator(
        task_id="pull_xcom_with_jinja",
        bash_command="echo \"big tables: {{ ti.xcom_pull(task_ids='summarize', key='big_tables') }}\"",
    )

    @task
    def inspect_context() -> None:
        """Everything Airflow knows about the running task is in the context."""
        ctx = get_current_context()
        ti = ctx["ti"]
        print("dag_id      :", ti.dag_id)
        print("task_id     :", ti.task_id)
        print("try_number  :", ti.try_number)
        print("run_id      :", ctx["run_id"])
        print("logical_date:", ctx["logical_date"])
        print("interval    :", ctx["data_interval_start"], "->", ctx["data_interval_end"])
        print("params      :", dict(ctx["params"]))
        print("context keys:", sorted(ctx.keys()))

    @task
    def read_variable() -> dict:
        """Variables = small global config stored in Airflow (Admin > Variables)."""
        cfg = Variable.get("olist_elt_config", default={}, deserialize_json=True)
        print("olist_elt_config =", cfg)
        return cfg

    # ------------------------------------------------------------------
    # Wiring
    # ------------------------------------------------------------------
    tables = list_source_tables()  # XComArg (a promise of a future value)
    counts = count_rows(tables)  # dependency list_source_tables >> count_rows
    summary = summarize(counts)

    say_hello >> tables
    report(summary["total_rows"], summary["biggest_table"]) >> pull_xcom_with_jinja
    summary >> pull_xcom_with_jinja  # make the explicit XCom dependency visible
    chain(say_hello, [inspect_context(), read_variable()])  # fan-out with chain()


taskflow_fundamentals()
