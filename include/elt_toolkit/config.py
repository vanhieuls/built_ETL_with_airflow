"""
Central configuration.

Keeping ids/names in ONE module means a DAG never hard-codes a connection id or
a schema name. Rename something here and every DAG follows.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# ---------------------------------------------------------------------------
# Airflow Connections (defined in airflow_settings.yaml -> Admin > Connections)
# ---------------------------------------------------------------------------
MYSQL_CONN_ID = "mysql_olist"  # -> container `mysql-8.0.36` on network elt_mysql_net
POSTGRES_CONN_ID = "postgres_dwh"  # -> container `de_psql` on network airflow
FS_LANDING_CONN_ID = "fs_landing"  # -> local folder include/landing (FileSensor)

# ---------------------------------------------------------------------------
# Airflow Pools (defined in airflow_settings.yaml -> Admin > Pools)
# A pool caps how many task instances can hit a resource at the same time,
# no matter how many DAGs / mapped tasks want to run.
# ---------------------------------------------------------------------------
MYSQL_POOL = "mysql_extract_pool"  # 2 slots: protect the source OLTP database
POSTGRES_POOL = "postgres_load_pool"  # 4 slots: protect the warehouse

# ---------------------------------------------------------------------------
# Warehouse layers (PostgreSQL schemas)
# ---------------------------------------------------------------------------
STAGING_SCHEMA = "staging"  # 1:1 raw copies of the MySQL tables
WAREHOUSE_SCHEMA = "warehouse"  # modelled dims / facts / marts
AUDIT_SCHEMA = "audit"  # pipeline metadata: loads, data quality, alerts

# ---------------------------------------------------------------------------
# Paths inside the containers
# ---------------------------------------------------------------------------
AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"))
INCLUDE_DIR = AIRFLOW_HOME / "include"
SQL_DIR = INCLUDE_DIR / "sql"
LANDING_DIR = INCLUDE_DIR / "landing"
ARCHIVE_DIR = LANDING_DIR / "archive"

# Owner shown in the UI for every DAG
OWNER = "data_engineer"


@dataclass(frozen=True)
class SourceTable:
    """Metadata about one source table in MySQL `olist`."""

    name: str
    primary_key: tuple[str, ...] = field(default_factory=tuple)
    # Rough size class: used to give big tables a higher priority_weight so
    # they start first (the "long pole" finishes earlier -> shorter DAG run).
    size: str = "small"  # small | medium | large

    @property
    def priority_weight(self) -> int:
        return {"small": 1, "medium": 5, "large": 10}[self.size]


# Order matters only for readability; loads run in parallel.
SOURCE_TABLES: list[SourceTable] = [
    SourceTable("product_category_name_translation", ("product_category_name",)),
    SourceTable("sellers", ("seller_id",)),
    SourceTable("customers", ("customer_id",), size="medium"),
    SourceTable("products", ("product_id",)),
    SourceTable("orders", ("order_id",), size="medium"),
    SourceTable("order_items", ("order_id", "order_item_id"), size="medium"),
    SourceTable("payments", ("order_id", "payment_sequential"), size="medium"),
    SourceTable("order_reviews", ("review_id", "order_id"), size="medium"),
    SourceTable("geolocation", (), size="large"),
]

SOURCE_TABLE_NAMES: list[str] = [t.name for t in SOURCE_TABLES]
SOURCE_TABLES_BY_NAME: dict[str, SourceTable] = {t.name: t for t in SOURCE_TABLES}
