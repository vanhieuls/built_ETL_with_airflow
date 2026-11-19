"""
### 05 - Data quality gates, branching & trigger rules

Runs automatically after DAG 04 publishes `warehouse_core`.

```
[hard gates] ─────────► run_soft_check[0..n] ─► route_on_results (BRANCH)
 column checks              (mapped; never fail,       ├─► all_checks_passed ───────┐
 table checks                return a result dict)     └─► raise_dq_warning ────────┤
 (fail = run fails)                                                                  ▼
                                                     record_results (trigger_rule=none_failed_min_one_success)
```

| Concept | Where |
|---|---|
| `SQLColumnCheckOperator` / `SQLTableCheckOperator` (common.sql provider) | hard gates |
| Hard vs soft checks (fail the run vs only warn) | design of the DAG |
| Dynamic mapping over a static list + `map_index_template` from the context | `run_soft_check` |
| `@task.branch` (choose which path runs, the other is SKIPPED) | `route_on_results` |
| **Trigger rules** (`none_failed_min_one_success`) - join after a branch | `record_results` |
| Calling a **Notifier** manually (severity=warning) | `raise_dq_warning` |
| Asset-scheduled DAG | `schedule=WAREHOUSE_CORE` |
| `one_failed` status task (writes `audit.dq_runs` even when gates fail) | `mark_dq_failed` |

Try: lower a threshold in `SOFT_CHECKS` (e.g. late_delivery_ratio max 0.01)
and re-run: the branch goes to `raise_dq_warning` and an alert lands in
`audit.alerts`.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator, SQLTableCheckOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TriggerRule, dag, get_current_context, task

from include.elt_toolkit.assets import WAREHOUSE_CORE, correlation_ids_from
from include.elt_toolkit.config import AUDIT_SCHEMA, POSTGRES_CONN_ID
from include.elt_toolkit.defaults import default_args
from include.elt_toolkit.hooks.warehouse import WarehouseHook
from include.elt_toolkit.notifiers import PipelineAlertNotifier

# Each soft check: a SQL returning ONE number + an allowed [min, max] range.
SOFT_CHECKS: list[dict] = [
    {
        "name": "staging_vs_fact_orders_diff",
        "sql": "SELECT (SELECT COUNT(*) FROM staging.orders) - (SELECT COUNT(*) FROM warehouse.fact_orders)",
        "min": 0,
        "max": 0,
    },
    {
        "name": "orphan_items_without_product",
        "sql": """SELECT COUNT(*) FROM warehouse.fact_order_items i
                  LEFT JOIN warehouse.dim_products p USING (product_id) WHERE p.product_id IS NULL""",
        "min": 0,
        "max": 0,
    },
    {
        "name": "unknown_category_ratio",
        "sql": "SELECT AVG((category_name_en = 'unknown')::int) FROM warehouse.dim_products",
        "min": 0,
        "max": 0.03,
    },
    {
        "name": "avg_review_score",
        "sql": "SELECT AVG(avg_review_score) FROM warehouse.fact_orders",
        "min": 3.5,
        "max": 5.0,
    },
    {
        "name": "late_delivery_ratio",
        "sql": "SELECT AVG(is_late_delivery::int) FROM warehouse.fact_orders",
        "min": 0,
        "max": 0.10,
    },
]


@dag(
    dag_id="05_data_quality",
    description="Hard + soft data-quality checks on the warehouse",
    schedule=WAREHOUSE_CORE,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args(retries=0),  # a failed check should NOT be retried
    tags=["05-data-quality", "branching", "trigger-rules", "assets"],
    doc_md=__doc__,
)
def data_quality():
    # ---------------- HARD GATES: failing any of these fails the DAG run ----
    column_checks = SQLColumnCheckOperator(
        task_id="fact_orders_column_checks",
        conn_id=POSTGRES_CONN_ID,
        table="warehouse.fact_orders",
        column_mapping={
            "order_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}},
            "customer_id": {"null_check": {"equal_to": 0}},
            "total_payment_value": {"min": {"geq_to": 0}},
        },
    )
    table_checks = SQLTableCheckOperator(
        task_id="warehouse_table_checks",
        conn_id=POSTGRES_CONN_ID,
        table="warehouse.fact_orders",
        checks={
            "row_count_check": {"check_statement": "COUNT(*) > 1000"},
            "purchase_date_not_null": {"check_statement": "COUNT(*) FILTER (WHERE purchase_date IS NULL) = 0"},
        },
    )

    # ---------------- SOFT CHECKS: mapped, never raise ----------------------
    @task(map_index_template="{{ check_name }}")
    def run_soft_check(check: dict) -> dict:
        get_current_context()["check_name"] = check["name"]  # used by map_index_template
        value = WarehouseHook().get_first(check["sql"])[0]
        value = float(value) if value is not None else None
        passed = value is not None and check["min"] <= value <= check["max"]
        print(f"{check['name']}: observed={value} allowed=[{check['min']}, {check['max']}] -> {passed}")
        return {
            "check_name": check["name"],
            "passed": passed,
            "observed": None if value is None else round(value, 4),
            "threshold": f"[{check['min']}, {check['max']}]",
        }

    results = run_soft_check.expand(check=SOFT_CHECKS)

    # ---------------- BRANCH ------------------------------------------------
    @task.branch
    def route_on_results(results: list[dict]) -> str:
        failed = [r["check_name"] for r in results if not r["passed"]]
        print("failed soft checks:", failed)
        return "raise_dq_warning" if failed else "all_checks_passed"

    all_checks_passed = EmptyOperator(task_id="all_checks_passed")

    @task
    def raise_dq_warning(results: list[dict]) -> None:
        failed = [f"{r['check_name']}={r['observed']} (allowed {r['threshold']})" for r in results if not r["passed"]]
        PipelineAlertNotifier(message="Soft DQ checks failed: " + "; ".join(failed), severity="warning")(
            get_current_context()
        )

    # Join after a branch: one of the two upstream paths is always SKIPPED, so
    # the default all_success would skip this task too. none_failed_min_one_success
    # = "run if nothing failed and at least one upstream succeeded".
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def record_results(results: list[dict], dag_run=None) -> None:
        WarehouseHook().insert_rows_dicts(
            AUDIT_SCHEMA,
            "data_quality_results",
            [
                {
                    "dag_id": dag_run.dag_id,
                    "run_id": dag_run.run_id,
                    "check_name": r["check_name"],
                    "passed": r["passed"],
                    "observed": str(r["observed"]),
                    "threshold": r["threshold"],
                }
                for r in results
            ],
        )

    # ---------------- FINAL STATUS (read by 09_master_orchestrator) ----------
    @task
    def get_correlation_ids(triggering_asset_events=None, dag_run=None) -> list[str]:
        return correlation_ids_from(triggering_asset_events, fallback=dag_run.run_id)

    def write_status(correlation_ids: list[str], status: str, run_id: str) -> None:
        WarehouseHook().insert_rows_dicts(
            AUDIT_SCHEMA,
            "dq_runs",
            [{"correlation_id": c, "dq_dag_run_id": run_id, "status": status} for c in correlation_ids],
        )
        print(f"DQ status={status} for correlation ids {correlation_ids}")

    @task
    def mark_dq_success(correlation_ids: list[str], dag_run=None) -> None:
        write_status(correlation_ids, "success", dag_run.run_id)

    # ONE_FAILED: runs as soon as any upstream task failed (or was upstream_failed),
    # e.g. a hard gate. Its sibling mark_dq_success is then upstream_failed, so
    # the DAG run is still marked FAILED.
    @task(trigger_rule=TriggerRule.ONE_FAILED)
    def mark_dq_failed(correlation_ids: list[str], dag_run=None) -> None:
        write_status(correlation_ids, "failed", dag_run.run_id)

    ids = get_correlation_ids()
    branch = route_on_results(results)
    warning = raise_dq_warning(results)
    recorded = record_results(results)
    success = mark_dq_success(ids)
    failed = mark_dq_failed(ids)

    ids >> [column_checks, table_checks]
    [column_checks, table_checks] >> results
    branch >> [all_checks_passed, warning]
    [all_checks_passed, warning] >> recorded
    recorded >> success
    [column_checks, table_checks, results, branch, recorded] >> failed


data_quality()
