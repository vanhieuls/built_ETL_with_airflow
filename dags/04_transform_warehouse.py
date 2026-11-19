"""
### 04 - Transform: staging -> warehouse (star schema)

The **T** of ELT, written as plain SQL files and orchestrated by Airflow
(this is what dbt would normally do - here you see the mechanics yourself).

**No cron schedule:** this DAG runs automatically whenever DAG 02 publishes
the `staging_olist` asset (data-aware scheduling).

```
bootstrap (SETUP) ─► [dimensions] ─► [facts] ─► publish_warehouse (Asset WAREHOUSE_CORE -> DAG 05)
                     dim_customers    fact_orders
                     dim_sellers      fact_order_items
                     dim_products          │
                     dim_date              └──► cleanup_tmp_tables (TEARDOWN: always runs)
```

| Concept | Where |
|---|---|
| **Asset-based schedule** (`schedule=STAGING_OLIST`) | `@dag(...)` |
| Reading the triggering asset event (`triggering_asset_events`) | `bootstrap` |
| `SQLExecuteQueryOperator` + `.sql` files + `template_searchpath` | every model |
| **TaskGroups** (`dimensions`, `facts`) | Graph view: collapsible boxes |
| **Setup / teardown** tasks | `bootstrap` / `cleanup_tmp_tables` |
| `params` rendered inside SQL (`{{ params.date_start }}`) | `dim_date.sql` |
| **Pools** (`postgres_load_pool`) | every model |
| **Idempotency**: build `__new` table then swap in one transaction | every `.sql` |
| Producing an asset with metadata (`outlet_events`) | `publish_warehouse` |

Try: make `fact_orders.sql` fail (typo) and run the DAG - the teardown still
cleans the half-built `__new` tables, and the DAG run is marked failed.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Param, TaskGroup, dag, task

from include.elt_toolkit.assets import STAGING_OLIST, WAREHOUSE_CORE, correlation_ids_from
from include.elt_toolkit.config import POSTGRES_CONN_ID, POSTGRES_POOL, SQL_DIR, STAGING_SCHEMA, WAREHOUSE_SCHEMA
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook

DIMENSIONS = ["dim_customers", "dim_sellers", "dim_products", "dim_date"]
FACTS = ["fact_orders", "fact_order_items"]

SQL_PARAMS = {"source_schema": STAGING_SCHEMA, "target_schema": WAREHOUSE_SCHEMA}


def sql_model(name: str) -> SQLExecuteQueryOperator:
    """Factory: one task per SQL model file (include/sql/warehouse/<name>.sql)."""
    return SQLExecuteQueryOperator(
        task_id=name,
        conn_id=POSTGRES_CONN_ID,
        sql=f"warehouse/{name}.sql",
        params=SQL_PARAMS,  # merged with the DAG-level params
        pool=POSTGRES_POOL,
        do_xcom_push=False,  # DDL returns nothing useful
    )


@dag(
    dag_id="04_transform_warehouse",
    description="Build dims & facts in the warehouse schema from staging",
    schedule=STAGING_OLIST,  # <- data-aware scheduling
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    template_searchpath=[str(SQL_DIR)],
    default_args=default_args(),
    params={
        "date_start": Param("2016-01-01", type="string", format="date"),
        "date_end": Param("2019-12-31", type="string", format="date"),
    },
    tags=["04-transform", "sql", "taskgroup", "setup-teardown", "assets"],
    doc_md=__doc__,
)
def transform_warehouse():
    @task
    def bootstrap(triggering_asset_events=None, dag_run=None) -> list[str]:
        # When the run was triggered by an asset, we can read the upstream event
        # (including the `extra` dict DAG 02 attached to it).
        if triggering_asset_events:
            for asset, events in triggering_asset_events.items():
                for ev in events:
                    print(f"Triggered by {getattr(asset, 'name', asset)}: extra={ev.extra}")
        else:
            print("Manual run (no triggering asset event).")
        WarehouseHook().ensure_schemas()
        # Forwarded to 05 through our own asset event (see publish_warehouse).
        return correlation_ids_from(triggering_asset_events, fallback=dag_run.run_id)

    correlation_ids = bootstrap()
    setup = correlation_ids.as_setup()

    with TaskGroup("dimensions", tooltip="Dimension tables") as dimensions:
        for name in DIMENSIONS:
            sql_model(name)

    with TaskGroup("facts", tooltip="Fact tables") as facts:
        for name in FACTS:
            sql_model(name)

    cleanup = SQLExecuteQueryOperator(
        task_id="cleanup_tmp_tables",
        conn_id=POSTGRES_CONN_ID,
        sql="warehouse/cleanup_tmp_tables.sql",
        params=SQL_PARAMS,
        do_xcom_push=False,
    ).as_teardown(setups=setup)

    @task(outlets=[WAREHOUSE_CORE])
    def publish_warehouse(correlation_ids: list[str], outlet_events=None) -> dict:
        hook = WarehouseHook()
        counts = {t: hook.row_count(WAREHOUSE_SCHEMA, t) for t in DIMENSIONS + FACTS}
        for t, c in counts.items():
            print(f"{WAREHOUSE_SCHEMA}.{t:<20} {c:>10,}")
        outlet_events[WAREHOUSE_CORE].extra = {"row_counts": counts, "correlation_ids": correlation_ids}
        return counts

    setup >> dimensions >> facts >> cleanup
    facts >> publish_warehouse(correlation_ids)


transform_warehouse()
