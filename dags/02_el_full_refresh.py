"""
### 02 - Extract & Load: MySQL -> PostgreSQL staging (full refresh)

The **E** and **L** of ELT. Copies all 9 Olist tables from the existing
`mysql-8.0.36` container into the `staging` schema of `de_psql`.

```
wait_for_source_tables ─► bootstrap_warehouse ─► plan_loads ─► load_table[0..8] ─► publish_staging (Asset)
   (custom sensor,           (idempotent DDL)       (reads       (CUSTOM operator,      emits STAGING_OLIST
    reschedule mode)                                  params)     dynamically mapped,     -> triggers DAG 04
                                                                  pool-limited)
```

| Concept | Where |
|---|---|
| Custom **Sensor** in `reschedule` mode | `wait_for_source_tables` |
| Custom **Operator** + custom **Hook** | `load_table` (`MySqlToPostgresOperator` / `WarehouseHook`) |
| **Dynamic task mapping** with `partial().expand_kwargs()` | `load_table` |
| `map_index_template` (readable names for mapped tasks) | `load_table` |
| **Pools** (max 2 concurrent MySQL extractions) | `pool=MYSQL_POOL` |
| Retries with **exponential backoff** | `load_table` |
| **Idempotency**: build `<table>__tmp` then atomic swap | `WarehouseHook.swap_table` |
| **Params** with an enum array (pick tables in the UI) | `params["tables"]` |
| **Assets** (data-aware scheduling) + asset event `extra` | `publish_staging` |
| `max_active_runs=1` (never two full loads at once) | `@dag(...)` |

Try: trigger with config `{"tables": ["sellers", "products"]}` and watch only
two mapped tasks appear. Then set the pool to 1 slot (Admin > Pools) and watch
the loads run one by one.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Param, dag, task

from include.elt_toolkit.assets import STAGING_OLIST
from include.elt_toolkit.config import MYSQL_POOL, SOURCE_TABLE_NAMES, STAGING_SCHEMA
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook
from include.elt_toolkit.operators.mysql_to_postgres import MySqlToPostgresOperator
from include.elt_toolkit.sensors.mysql_table_ready import MySqlTableReadySensor


@dag(
    dag_id="02_el_full_refresh",
    description="Full refresh of all Olist tables: MySQL -> Postgres staging",
    schedule=None,  # triggered manually or by 09_master_orchestrator
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args(),
    params={
        "tables": Param(
            SOURCE_TABLE_NAMES,
            type="array",
            items={"type": "string", "enum": SOURCE_TABLE_NAMES},
            description="Which tables to (re)load",
        ),
        "chunk_size": Param(50_000, type="integer", minimum=1_000, maximum=500_000),
    },
    tags=["02-extract-load", "mysql", "postgres", "mapping", "pools", "assets"],
    doc_md=__doc__,
)
def el_full_refresh():
    # 1) Wait until the source is actually there. In `reschedule` mode the
    #    sensor frees its worker slot between pokes.
    wait_for_source = MySqlTableReadySensor(
        task_id="wait_for_source_tables",
        tables=SOURCE_TABLE_NAMES,
        mode="reschedule",
        poke_interval=60,
        timeout=30 * 60,
    )

    # 2) Make sure schemas/audit tables exist (safe to run every time).
    @task
    def bootstrap_warehouse() -> None:
        WarehouseHook().ensure_schemas()

    # 3) Turn params into a list of kwargs dicts -> one mapped task per dict.
    @task
    def plan_loads(params: dict | None = None) -> list[dict]:
        tables = params["tables"] or SOURCE_TABLE_NAMES
        plan = [{"source_table": t, "chunk_size": params["chunk_size"]} for t in tables]
        print(f"Planning {len(plan)} loads: {[p['source_table'] for p in plan]}")
        return plan

    # 4) DYNAMIC TASK MAPPING with a custom operator.
    #    partial(...)       -> arguments shared by every mapped instance
    #    expand_kwargs(...) -> one instance per dict, decided at RUNTIME
    plan = plan_loads()
    load_table = MySqlToPostgresOperator.partial(
        task_id="load_table",
        target_schema=STAGING_SCHEMA,
        mode="full_refresh",
        pool=MYSQL_POOL,
        retries=3,
        retry_delay=timedelta(seconds=10),
        retry_exponential_backoff=True,  # 10s, 20s, 40s ... (with jitter)
        max_retry_delay=timedelta(minutes=2),
        map_index_template="{{ task.source_table }}",
    ).expand_kwargs(plan)

    # 5) Runs only if ALL mapped loads succeeded (default trigger_rule=all_success)
    #    and then emits an asset event -> DAG 04 is scheduled automatically.
    @task(outlets=[STAGING_OLIST])
    def publish_staging(results: list[dict], outlet_events=None, dag_run=None) -> dict:
        summary = {r["table"]: r["rows"] for r in results}
        total = sum(summary.values())
        for table, rows in sorted(summary.items()):
            print(f"{table:<40} {rows:>10,}")
        print(f"TOTAL {total:,} rows")
        # Attach metadata to the asset event (visible in the Assets view and
        # readable by the consuming DAG through `triggering_asset_events`).
        # correlation_id lets 09_master_orchestrator recognise the downstream
        # 04 -> 05 runs that were caused by ITS trigger (defaults to our run_id).
        correlation_id = (dag_run.conf or {}).get("correlation_id", dag_run.run_id)
        outlet_events[STAGING_OLIST].extra = {
            "tables": summary,
            "total_rows": total,
            "correlation_id": correlation_id,
        }
        return summary

    wait_for_source >> bootstrap_warehouse() >> plan
    publish_staging(load_table.output)


el_full_refresh()
