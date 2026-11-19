"""
### 07 - Dynamic task mapping: all the patterns

Requires the warehouse (run 02 -> 04 first). Builds a per-state sales report.

| Pattern | Task(s) | Result in the Grid view |
|---|---|---|
| `expand()` over a list computed at **runtime** | `state_metrics` | one task per Brazilian state (27) |
| `map_index_template` | `state_metrics` | instances named "SP", "RJ"... instead of 0,1,2 |
| `max_active_tis_per_dagrun` | `state_metrics` | at most 4 run at the same time |
| **map-reduce**: a normal task consuming all mapped results | `save_state_report` | single task |
| `.map()` - transform each XCom element *before* expanding | `category_stats` | |
| `partial()` + `expand_kwargs()` on a **classic** operator | `category_stats` | `SQLExecuteQueryOperator` x N |
| **Mapped task group** (a mini pipeline per element) | `category_pipeline` | extract -> score per category |
| **Cross product** (expand over 2 lists) | `yearly_state_revenue` | 2 states x 2 years = 4 tasks |
| Idempotent upsert keyed by `(report_date, state)` | `save_state_report` | |

Try: trigger with `{"top_n_categories": 10}` and watch the mapped group grow.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Param, dag, get_current_context, task, task_group

from include.elt_toolkit.config import POSTGRES_CONN_ID, POSTGRES_POOL
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook


def category_to_query_kwargs(category: str) -> dict:
    """Used with .map(): runs for each element of the upstream XCom list."""
    return {
        "sql": """
            SELECT p.category_name_en, COUNT(*) AS items, ROUND(SUM(i.price)::numeric, 2) AS revenue
            FROM warehouse.fact_order_items i
            JOIN warehouse.dim_products p USING (product_id)
            WHERE p.category_name_en = %(category)s
            GROUP BY 1
        """,
        "parameters": {"category": category},
    }


@dag(
    dag_id="07_dynamic_mapping_patterns",
    description="expand / expand_kwargs / map / mapped task groups / map-reduce",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args(),
    params={"top_n_categories": Param(5, type="integer", minimum=1, maximum=30)},
    tags=["07-dynamic-mapping", "map-reduce", "taskgroup"],
    doc_md=__doc__,
)
def dynamic_mapping_patterns():
    # ------------------------------------------------------------------
    # Pattern 1: runtime fan-out + map-reduce
    # ------------------------------------------------------------------
    @task
    def get_states() -> list[str]:
        rows = WarehouseHook().get_records(
            "SELECT DISTINCT customer_state FROM warehouse.dim_customers ORDER BY 1"
        )
        return [r[0] for r in rows]

    @task(
        pool=POSTGRES_POOL,
        max_active_tis_per_dagrun=4,
        map_index_template="{{ state }}",
    )
    def state_metrics(state: str) -> dict:
        get_current_context()["state"] = state
        row = WarehouseHook().get_first(
            """
            SELECT COUNT(*), COALESCE(SUM(f.total_payment_value), 0),
                   AVG(f.avg_review_score), AVG(f.is_late_delivery::int)
            FROM warehouse.fact_orders f
            JOIN warehouse.dim_customers c USING (customer_id)
            WHERE c.customer_state = %s
            """,
            parameters=(state,),
        )
        return {
            "customer_state": state,
            "orders_count": int(row[0]),
            "revenue": float(row[1]),
            "avg_review": None if row[2] is None else round(float(row[2]), 2),
            "late_ratio": None if row[3] is None else round(float(row[3]), 4),
        }

    @task
    def save_state_report(metrics: list[dict], dag_run=None) -> None:
        """REDUCE step: receives the list of ALL mapped results."""
        # AIRFLOW 3: manual and asset-triggered runs may have logical_date=None
        # (so `ds` is None too). `run_after` is always set -> safe fallback.
        report_date = (dag_run.logical_date or dag_run.run_after).date()
        hook = WarehouseHook()
        hook.ensure_schemas()
        hook.run("DELETE FROM warehouse.state_sales_report WHERE report_date = %s", parameters=(report_date,))
        hook.insert_rows_dicts(
            "warehouse", "state_sales_report", [{"report_date": report_date, **m} for m in metrics]
        )
        top = sorted(metrics, key=lambda m: m["revenue"], reverse=True)[:5]
        print("Top 5 states by revenue:")
        for m in top:
            print(f"  {m['customer_state']}: {m['revenue']:>14,.2f}  ({m['orders_count']} orders)")

    save_state_report(state_metrics.expand(state=get_states()))

    # ------------------------------------------------------------------
    # Pattern 2: .map() + expand_kwargs() on a classic operator
    # ------------------------------------------------------------------
    @task
    def top_categories(params: dict | None = None) -> list[str]:
        rows = WarehouseHook().get_records(
            """
            SELECT p.category_name_en
            FROM warehouse.fact_order_items i JOIN warehouse.dim_products p USING (product_id)
            GROUP BY 1 ORDER BY SUM(i.price) DESC LIMIT %s
            """,
            parameters=(params["top_n_categories"],),
        )
        return [r[0] for r in rows]

    categories = top_categories()

    SQLExecuteQueryOperator.partial(
        task_id="category_stats",
        conn_id=POSTGRES_CONN_ID,
        map_index_template="{{ task.parameters['category'] }}",
    ).expand_kwargs(categories.map(category_to_query_kwargs))

    # ------------------------------------------------------------------
    # Pattern 3: mapped task group - a small pipeline per category
    # ------------------------------------------------------------------
    @task_group
    def category_pipeline(category: str):
        @task
        def extract(category: str) -> dict:
            row = WarehouseHook().get_first(
                """
                SELECT AVG(f.avg_review_score), AVG(f.is_late_delivery::int)
                FROM warehouse.fact_order_items i
                JOIN warehouse.dim_products p USING (product_id)
                JOIN warehouse.fact_orders f USING (order_id)
                WHERE p.category_name_en = %s
                """,
                parameters=(category,),
            )
            return {"category": category, "avg_review": float(row[0] or 0), "late_ratio": float(row[1] or 0)}

        @task
        def score(stats: dict) -> dict:
            # toy "health score": good reviews and few late deliveries
            stats["health_score"] = round(stats["avg_review"] * 20 - stats["late_ratio"] * 100, 1)
            print(stats)
            return stats

        return score(extract(category))

    @task
    def rank_categories(scored: list[dict]) -> None:
        for s in sorted(scored, key=lambda s: s["health_score"], reverse=True):
            print(f"{s['category']:<35} health={s['health_score']}")

    rank_categories(category_pipeline.expand(category=categories))

    # ------------------------------------------------------------------
    # Pattern 4: cross product - expanding over TWO arguments
    # ------------------------------------------------------------------
    @task(map_index_template="{{ label }}")
    def yearly_state_revenue(state: str, year: int) -> float:
        get_current_context()["label"] = f"{state}-{year}"
        value = WarehouseHook().get_first(
            """
            SELECT COALESCE(SUM(f.total_payment_value), 0)
            FROM warehouse.fact_orders f JOIN warehouse.dim_customers c USING (customer_id)
            WHERE c.customer_state = %s AND EXTRACT(YEAR FROM f.purchase_date) = %s
            """,
            parameters=(state, year),
        )[0]
        print(f"{state} {year}: {float(value):,.2f}")
        return float(value)

    yearly_state_revenue.expand(state=["SP", "RJ"], year=[2017, 2018])


dynamic_mapping_patterns()
