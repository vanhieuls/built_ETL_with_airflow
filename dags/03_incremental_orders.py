"""
### 03 - Incremental load by data interval (+ backfill)

Real pipelines rarely reload everything. This DAG processes **one day of
orders per DAG run**, using the run's *data interval* as the window.

```
source_has_orders ─► extract_order_lines ─► upsert_daily_sales (Asset: DAILY_SALES)
 (@task.short_circuit)  (delete+insert of       (INSERT ... ON CONFLICT
  skip empty days        the day's slice)         DO UPDATE)
```

| Concept | Where |
|---|---|
| `CronDataIntervalTimetable` + `data_interval_start/end` | everywhere (Jinja + Python) |
| **Idempotency #1** delete + insert of a slice | `extract_order_lines` (`mode="delete_insert"`) |
| **Idempotency #2** UPSERT (`ON CONFLICT DO UPDATE`) | `upsert_daily_sales.sql` |
| `@task.short_circuit` (skip downstream when no data) | `source_has_orders` |
| `template_searchpath` + `.sql` files rendered by Jinja | `include/sql/incremental/*.sql` |
| **Backfill** of historical dates | see below |
| `max_active_runs` / `max_active_tasks` | `@dag(...)` |

**Backfill the Olist history** (data spans 2016-09 -> 2018-10):

```bash
astro dev run backfill create --dag-id 03_incremental_orders \
    --from-date 2017-11-20 --to-date 2017-11-27 --max-active-runs 3
```
or in the UI: DAG page -> **Trigger** -> **Backfill** tab.
Run the same backfill twice: row counts in `warehouse.daily_sales` stay
identical - that is idempotency.

Note: `catchup=False`, so unpausing the DAG only runs *yesterday*
(which has no Olist data -> the short-circuit skips everything).
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.sdk import CronDataIntervalTimetable, dag, task

from include.elt_toolkit.assets import DAILY_SALES
from include.elt_toolkit.config import MYSQL_CONN_ID, MYSQL_POOL, POSTGRES_CONN_ID, SQL_DIR, STAGING_SCHEMA
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook
from include.elt_toolkit.operators.mysql_to_postgres import MySqlToPostgresOperator


@dag(
    dag_id="03_incremental_orders",
    description="Daily incremental load of order lines + idempotent daily_sales upsert",
    # !!! AIRFLOW 3 GOTCHA: schedule="@daily" now means CronTriggerTimetable,
    # whose runs have data_interval_start == data_interval_end (a point in
    # time, no window). Interval-based incremental loads need the explicit
    # CronDataIntervalTimetable: run for 2017-11-24 covers [11-24, 11-25).
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2016, 9, 1),
    catchup=False,
    max_active_runs=3,  # at most 3 days processed in parallel during a backfill
    max_active_tasks=6,
    template_searchpath=[str(SQL_DIR)],  # lets operators find "incremental/x.sql"
    default_args=default_args(),
    tags=["03-incremental", "idempotency", "backfill", "short-circuit"],
    doc_md=__doc__,
)
def incremental_orders():
    @task.short_circuit
    def source_has_orders(data_interval_start=None, data_interval_end=None) -> bool:
        """Return False -> every downstream task is SKIPPED (not failed)."""
        start, end = data_interval_start.strftime("%Y-%m-%d"), data_interval_end.strftime("%Y-%m-%d")
        count = MySqlHook(mysql_conn_id=MYSQL_CONN_ID).get_first(
            "SELECT COUNT(*) FROM orders WHERE order_purchase_timestamp >= %s AND order_purchase_timestamp < %s",
            parameters=(start, end),
        )[0]
        print(f"Window [{start}, {end}) has {count} orders in MySQL")
        if count:
            WarehouseHook().ensure_schemas()
        return count > 0

    extract_order_lines = MySqlToPostgresOperator(
        task_id="extract_order_lines",
        source_table="orders",
        source_sql="incremental/extract_order_lines.sql",  # a FILE, rendered by Jinja
        target_schema=STAGING_SCHEMA,
        target_table="order_lines_incremental",
        mode="delete_insert",
        delete_where=(
            "purchase_date >= '{{ data_interval_start | ds }}' AND purchase_date < '{{ data_interval_end | ds }}'"
        ),
        pool=MYSQL_POOL,
    )

    upsert_daily_sales = SQLExecuteQueryOperator(
        task_id="upsert_daily_sales",
        conn_id=POSTGRES_CONN_ID,
        sql="incremental/upsert_daily_sales.sql",
        outlets=[DAILY_SALES],
    )

    source_has_orders() >> extract_order_lines >> upsert_daily_sales


incremental_orders()
