"""
DAG integrity tests: run with `astro dev pytest` (or .\\scripts\\setup.ps1 test).

They check *structure*, not data, so they need no database or connections:
  * every DAG file imports without errors
  * project conventions (tags, owner, retries, doc_md, catchup)
  * a few specific wiring rules this project relies on
"""

from __future__ import annotations

import os

import pytest
from airflow.models import DagBag

DAGS_FOLDER = os.path.join(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"), "dags")


@pytest.fixture(scope="session")
def dag_bag() -> DagBag:
    return DagBag(dag_folder=DAGS_FOLDER, include_examples=False)


def test_no_import_errors(dag_bag):
    assert not dag_bag.import_errors, f"Import errors: {dag_bag.import_errors}"


def test_expected_dags_present(dag_bag):
    expected = {
        "01_taskflow_fundamentals",
        "02_el_full_refresh",
        "03_incremental_orders",
        "04_transform_warehouse",
        "05_data_quality",
        "06_file_ingestion",
        "06_simulate_partner_drop",
        "07_dynamic_mapping_patterns",
        "08_reliability_and_alerting",
        "09_master_orchestrator",
    }
    assert expected <= set(dag_bag.dag_ids)


@pytest.mark.parametrize("dag_id", sorted(DagBag(dag_folder=DAGS_FOLDER, include_examples=False).dag_ids))
def test_conventions(dag_bag, dag_id):
    dag = dag_bag.dags[dag_id]
    assert dag.tags, f"{dag_id} has no tags"
    assert dag.owner == "data_engineer", f"{dag_id} owner is {dag.owner}"
    assert dag.catchup is False, f"{dag_id} should not catch up implicitly (use backfills)"
    assert "retries" in dag.default_args, f"{dag_id} must define retries in default_args"


def test_full_refresh_uses_pool_and_mapping(dag_bag):
    dag = dag_bag.dags["02_el_full_refresh"]
    load = dag.get_task("load_table")
    assert load.pool == "mysql_extract_pool"
    assert type(load).__name__ == "MappedOperator", "load_table must be dynamically mapped"


def test_incremental_uses_data_interval_timetable(dag_bag):
    """Airflow 3: '@daily' has no data interval; we need CronDataIntervalTimetable."""
    dag = dag_bag.dags["03_incremental_orders"]
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"


def test_asset_chain(dag_bag):
    """02 produces staging_olist -> 04 consumes it and produces warehouse_core -> 05."""
    publish = dag_bag.dags["02_el_full_refresh"].get_task("publish_staging")
    assert [o.name for o in publish.outlets] == ["staging_olist"]

    publish_wh = dag_bag.dags["04_transform_warehouse"].get_task("publish_warehouse")
    assert [o.name for o in publish_wh.outlets] == ["warehouse_core"]


def test_teardown_wired(dag_bag):
    dag = dag_bag.dags["04_transform_warehouse"]
    assert dag.get_task("cleanup_tmp_tables").is_teardown
    assert dag.get_task("bootstrap").is_setup
