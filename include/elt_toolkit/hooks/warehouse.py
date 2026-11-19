"""
CUSTOM HOOK
===========

A Hook is Airflow's abstraction for "a client to an external system".
It knows how to:
  * look up credentials from an Airflow Connection (by conn_id), and
  * expose a convenient Python API to talk to the system.

Here we EXTEND the official `PostgresHook` (inheritance = we keep everything it
already does: get_conn(), run(), get_records(), get_sqlalchemy_engine()...)
and add warehouse-specific helpers that several DAGs reuse:

  * ensure_schemas()           - idempotent DDL bootstrap
  * load_dataframe_copy()      - fast bulk load with PostgreSQL COPY
  * swap_table()               - atomic "build then swap" (idempotent full refresh)
  * delete_insert()            - idempotent partition overwrite
  * record_load()              - write an audit row about every load

Rule of thumb: Hooks contain *I/O logic*, Operators contain *task logic*.
"""

from __future__ import annotations

import csv
import io
import json
import logging
from collections.abc import Iterable
from typing import Any

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.elt_toolkit.config import AUDIT_SCHEMA, POSTGRES_CONN_ID, SQL_DIR

log = logging.getLogger(__name__)


class WarehouseHook(PostgresHook):
    """PostgresHook + helpers for the Olist warehouse (`de_psql`)."""

    hook_name = "Olist Warehouse (Postgres)"

    def __init__(self, postgres_conn_id: str = POSTGRES_CONN_ID, **kwargs: Any) -> None:
        super().__init__(postgres_conn_id=postgres_conn_id, **kwargs)

    # ------------------------------------------------------------------ DDL
    def ensure_schemas(self) -> None:
        """Run include/sql/setup/create_warehouse.sql (safe to run many times)."""
        ddl = (SQL_DIR / "setup" / "create_warehouse.sql").read_text(encoding="utf-8")
        # Many mapped tasks may call this at the same moment. Concurrent
        # "CREATE TABLE IF NOT EXISTS" can still collide in Postgres, so we
        # serialise it with a transaction-scoped advisory lock.
        self.run(f"SELECT pg_advisory_xact_lock(424242);\n{ddl}", autocommit=False)
        log.info("Warehouse schemas/tables are in place.")

    def table_exists(self, schema: str, table: str) -> bool:
        row = self.get_first(
            "SELECT to_regclass(%s) IS NOT NULL", parameters=(f'{schema}."{table}"',)
        )
        return bool(row and row[0])

    def row_count(self, schema: str, table: str) -> int:
        return int(self.get_first(f'SELECT COUNT(*) FROM {schema}."{table}"')[0])

    # ----------------------------------------------------------- bulk load
    @staticmethod
    def _copy_rows(cursor: Any, sql: str, buffer: io.StringIO) -> None:
        """COPY works on both psycopg2 (copy_expert) and psycopg3 (copy)."""
        if hasattr(cursor, "copy_expert"):  # psycopg2
            cursor.copy_expert(sql, buffer)
        else:  # psycopg (v3)
            with cursor.copy(sql) as copy:
                copy.write(buffer.getvalue())

    def load_dataframe_copy(self, df: pd.DataFrame, schema: str, table: str, conn: Any = None) -> int:
        """
        Append a DataFrame into an EXISTING table using PostgreSQL COPY.
        COPY is 10-50x faster than INSERT ... VALUES for large tables.
        """
        if df.empty:
            return 0
        buffer = io.StringIO()
        # NULLs are written as empty unquoted fields; strings are quoted.
        df.to_csv(buffer, index=False, header=False, quoting=csv.QUOTE_MINIMAL, na_rep="")
        buffer.seek(0)
        columns = ", ".join(f'"{c}"' for c in df.columns)
        sql = f'COPY {schema}."{table}" ({columns}) FROM STDIN WITH (FORMAT csv, NULL \'\')'

        own_conn = conn is None
        conn = conn or self.get_conn()
        try:
            with conn.cursor() as cur:
                self._copy_rows(cur, sql, buffer)
            if own_conn:
                conn.commit()
        finally:
            if own_conn:
                conn.close()
        return len(df)

    def create_table_like_frame(self, df: pd.DataFrame, schema: str, table: str) -> None:
        """Create (or re-create) an empty table whose columns match a DataFrame."""
        engine = self.get_sqlalchemy_engine()
        df.head(0).to_sql(table, engine, schema=schema, if_exists="replace", index=False)

    def create_table_if_missing_like_frame(self, df: pd.DataFrame, schema: str, table: str) -> None:
        """
        Concurrency-safe "CREATE TABLE IF NOT EXISTS" from a DataFrame's columns.

        Never use to_sql(if_exists="replace") on a table that other runs WRITE
        to: two parallel backfill runs would both see "missing", and the second
        one's DROP+CREATE would wipe the rows the first one just committed.
        Here pandas only *generates* the DDL; a transaction-scoped advisory
        lock per table serialises concurrent creators.
        """
        ddl = pd.io.sql.get_schema(df.head(0), table, con=self.get_sqlalchemy_engine(), schema=schema)
        ddl = ddl.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
        self.run(
            [f"SELECT pg_advisory_xact_lock(hashtext('{schema}.{table}'))", ddl],
            autocommit=False,  # lock + DDL in one transaction
        )

    def truncate(self, schema: str, table: str) -> None:
        self.run(f'TRUNCATE TABLE {schema}."{table}"', autocommit=True)

    # -------------------------------------------------- idempotency patterns
    def swap_table(self, schema: str, tmp_table: str, final_table: str) -> None:
        """
        PATTERN: build-then-swap (a.k.a. blue/green table).
        We load everything into `<table>__tmp`, then in ONE transaction drop the
        old table and rename the new one. Readers see either the old or the new
        data - never a half-loaded table - and re-running is always safe.
        """
        self.run(
            [
                f'DROP TABLE IF EXISTS {schema}."{final_table}"',
                f'ALTER TABLE {schema}."{tmp_table}" RENAME TO "{final_table}"',
            ],
            autocommit=False,  # both statements in a single transaction
        )

    def delete_insert(
        self,
        df: pd.DataFrame,
        schema: str,
        table: str,
        delete_where: str,
        parameters: dict[str, Any] | None = None,
    ) -> int:
        """
        PATTERN: delete + insert (partition overwrite).
        Delete the slice we are about to (re)write, then insert it - in one
        transaction. Running the same slice twice gives the same result.
        """
        conn = self.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(f'DELETE FROM {schema}."{table}" WHERE {delete_where}', parameters or None)
                deleted = cur.rowcount
            inserted = self.load_dataframe_copy(df, schema, table, conn=conn)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        log.info("%s.%s: deleted %s rows, inserted %s rows", schema, table, deleted, inserted)
        return inserted

    # ---------------------------------------------------------------- audit
    def record_load(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        target_table: str,
        mode: str,
        rows_loaded: int,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Insert one row into audit.load_history (observability)."""
        self.run(
            f"""
            INSERT INTO {AUDIT_SCHEMA}.load_history
                (dag_id, run_id, task_id, target_table, load_mode, rows_loaded, extra)
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
            """,
            parameters=(dag_id, run_id, task_id, target_table, mode, rows_loaded, json.dumps(extra or {}, default=str)),
            autocommit=True,
        )

    def insert_rows_dicts(self, schema: str, table: str, rows: Iterable[dict[str, Any]]) -> int:
        """Small helper to insert a list of dicts (used for audit tables)."""
        rows = list(rows)
        if not rows:
            return 0
        cols = list(rows[0].keys())
        self.insert_rows(
            table=f"{schema}.{table}",
            rows=[tuple(r[c] for c in cols) for r in rows],
            target_fields=cols,
        )
        return len(rows)
