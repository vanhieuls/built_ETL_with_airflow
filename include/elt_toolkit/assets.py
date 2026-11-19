"""
Assets = Airflow's data-aware scheduling primitive (called "Datasets" in Airflow 2).

A producer task declares `outlets=[SOME_ASSET]`. When that task SUCCEEDS,
Airflow records an "asset event". Any DAG whose `schedule=` references that
asset is then triggered automatically - no cron, no sensors, no polling.

    02_el_full_refresh  --(STAGING_OLIST)-->  04_transform_warehouse
    04_transform_warehouse --(WAREHOUSE_CORE)--> 05_data_quality
    03_incremental_orders  --(DAILY_SALES)-->  (visible in the Assets view)

The URI is just an identifier: Airflow never connects to it. We still use a
real-looking URI so the lineage graph in the UI is self-explanatory.
"""

from __future__ import annotations

from airflow.sdk import Asset

# Produced by 02_el_full_refresh after ALL staging tables were reloaded.
STAGING_OLIST = Asset(
    name="staging_olist",
    uri="postgres://de_psql:5432/postgres/staging/olist",
    group="staging",
)

# Produced by 04_transform_warehouse after dims + facts are rebuilt.
WAREHOUSE_CORE = Asset(
    name="warehouse_core",
    uri="postgres://de_psql:5432/postgres/warehouse/core",
    group="warehouse",
)

# Produced by 03_incremental_orders for every processed day.
DAILY_SALES = Asset(
    name="warehouse_daily_sales",
    uri="postgres://de_psql:5432/postgres/warehouse/daily_sales",
    group="warehouse",
)

# Produced by 06_file_ingestion when a partner file has been loaded.
LANDING_REVIEWS = Asset(
    name="staging_landing_reviews",
    uri="postgres://de_psql:5432/postgres/staging/landing_reviews",
    group="staging",
)


def correlation_ids_from(triggering_asset_events, fallback: str) -> list[str]:
    """
    Collect the correlation ids carried in the `extra` of the asset events
    that triggered this run (02 sets "correlation_id", 04 forwards
    "correlation_ids"). Several upstream runs can be batched into ONE
    asset-triggered run, which is why this returns a list.
    Manual runs have no triggering events -> [fallback] (usually our run_id).
    """
    ids: set[str] = set()
    for events in (triggering_asset_events or {}).values():
        for event in events:
            extra = event.extra or {}
            ids.update(extra.get("correlation_ids") or [])
            if extra.get("correlation_id"):
                ids.add(extra["correlation_id"])
    return sorted(ids) or [fallback]
