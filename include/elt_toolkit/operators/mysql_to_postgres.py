"""
CUSTOM OPERATOR
===============

An Operator is a *template for a task*. You subclass `BaseOperator` and
implement `execute(self, context)`. Whatever `execute` returns is pushed to
XCom automatically (key "return_value").

Things this operator teaches:
  * `template_fields`   - which constructor args are rendered with Jinja
                          (e.g. "{{ data_interval_start }}") before execute().
  * `template_ext`      - if a templated field ends with .sql, Airflow loads the
                          FILE and renders it (looked up in template_searchpath).
  * `ui_color`          - colour of the task box in the Graph view.
  * Using Hooks inside an operator (operators orchestrate, hooks do I/O).
  * Chunked, streaming extraction (constant memory for any table size).
  * Two idempotent write modes: "full_refresh" (build + swap) and
    "delete_insert" (overwrite a slice).
  * Returning a small dict -> XCom (never return DataFrames: XCom lives in the
    metadata DB and must stay small!).
"""

from __future__ import annotations

import datetime
import decimal
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import pandas as pd
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.sdk import BaseOperator

from include.elt_toolkit.config import MYSQL_CONN_ID, POSTGRES_CONN_ID, STAGING_SCHEMA
from include.elt_toolkit.hooks.warehouse import WarehouseHook

if TYPE_CHECKING:
    from airflow.sdk import Context

VALID_MODES = ("full_refresh", "delete_insert")


class MySqlToPostgresOperator(BaseOperator):
    """
    Copy the result of a MySQL query into a PostgreSQL table.

    :param source_table: MySQL table name (used for the default query and as
        default target table name).
    :param source_sql: optional custom SELECT (templated, may be a .sql file).
    :param target_table: Postgres table (default: same as source_table).
    :param target_schema: Postgres schema (default: staging).
    :param mode: "full_refresh" or "delete_insert".
    :param delete_where: SQL predicate used by delete_insert mode (templated).
    :param chunk_size: rows fetched per round trip from MySQL.
    """

    template_fields: Sequence[str] = ("source_sql", "target_table", "delete_where")
    template_ext: Sequence[str] = (".sql",)
    template_fields_renderers = {"source_sql": "sql", "delete_where": "sql"}
    ui_color = "#e8f4fd"

    def __init__(
        self,
        *,
        source_table: str,
        source_sql: str | None = None,
        target_table: str | None = None,
        target_schema: str = STAGING_SCHEMA,
        mode: str = "full_refresh",
        delete_where: str | None = None,
        chunk_size: int = 50_000,
        mysql_conn_id: str = MYSQL_CONN_ID,
        postgres_conn_id: str = POSTGRES_CONN_ID,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if mode not in VALID_MODES:
            raise ValueError(f"mode must be one of {VALID_MODES}, got {mode!r}")
        if mode == "delete_insert" and not delete_where:
            raise ValueError("delete_insert mode requires `delete_where`")
        self.source_table = source_table
        self.source_sql = source_sql or f"SELECT * FROM `{source_table}`"
        self.target_table = target_table or source_table
        self.target_schema = target_schema
        self.mode = mode
        self.delete_where = delete_where
        self.chunk_size = chunk_size
        self.mysql_conn_id = mysql_conn_id
        self.postgres_conn_id = postgres_conn_id

    # ----------------------------------------------------------------------
    @staticmethod
    def _normalize_types(df: pd.DataFrame) -> pd.DataFrame:
        """
        The MySQL driver returns DATE values as python `datetime.date` and
        DECIMAL as `decimal.Decimal`. pandas keeps them as generic `object`
        columns and `to_sql` would create TEXT columns. Convert them so the
        staging tables get real TIMESTAMP / DOUBLE PRECISION types.
        """
        for col in df.columns:
            if df[col].dtype != object:
                continue
            sample = df[col].dropna()
            if sample.empty:
                continue
            first = sample.iloc[0]
            if isinstance(first, (datetime.date, datetime.datetime)):
                df[col] = pd.to_datetime(df[col], errors="coerce")
            elif isinstance(first, decimal.Decimal):
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df

    def _iter_chunks(self, mysql: MySqlHook):
        """Stream the query result in chunks (server-side cursor)."""
        engine = mysql.get_sqlalchemy_engine()
        with engine.connect().execution_options(stream_results=True) as conn:
            for chunk in pd.read_sql(self.source_sql, conn, chunksize=self.chunk_size):
                yield self._normalize_types(chunk)

    def execute(self, context: Context) -> dict[str, Any]:
        mysql = MySqlHook(mysql_conn_id=self.mysql_conn_id)
        wh = WarehouseHook(postgres_conn_id=self.postgres_conn_id)
        wh.ensure_schemas()

        self.log.info("Mode=%s | %s -> %s.%s", self.mode, self.source_table, self.target_schema, self.target_table)
        self.log.info("Source query:\n%s", self.source_sql)

        if self.mode == "full_refresh":
            rows = self._full_refresh(mysql, wh)
        else:
            rows = self._delete_insert(mysql, wh)

        ti = context["ti"]
        wh.record_load(
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            target_table=f"{self.target_schema}.{self.target_table}",
            mode=self.mode,
            rows_loaded=rows,
            extra={"map_index": ti.map_index, "chunk_size": self.chunk_size},
        )
        self.log.info("Loaded %s rows into %s.%s", rows, self.target_schema, self.target_table)
        # Small, JSON-serialisable result -> XCom
        return {"table": self.target_table, "rows": rows, "mode": self.mode}

    # ----------------------------------------------------------------------
    @staticmethod
    def _align_to_schema(chunk: pd.DataFrame, schema_dtypes: pd.Series) -> pd.DataFrame:
        """
        The target table's column types come from the FIRST chunk. If a column
        was int64 there (no NULLs) but a later chunk contains NULLs, pandas
        makes it float64 and to_csv would write "52.0" -> COPY into BIGINT fails.
        Nullable Int64 writes "52" and an empty field for NULL.
        """
        for col, first_dtype in schema_dtypes.items():
            if col in chunk and first_dtype.kind in "iu" and chunk[col].dtype.kind == "f":
                chunk[col] = chunk[col].astype("Int64")
        return chunk

    def _full_refresh(self, mysql: MySqlHook, wh: WarehouseHook) -> int:
        tmp_table = f"{self.target_table}__tmp"
        total = 0
        schema_dtypes: pd.Series | None = None
        try:
            for i, chunk in enumerate(self._iter_chunks(mysql)):
                # pandas yields ONE empty frame for an empty result: it carries
                # no type information, so it must not define the table.
                if chunk.empty:
                    continue
                if schema_dtypes is None:
                    wh.create_table_like_frame(chunk, self.target_schema, tmp_table)
                    schema_dtypes = chunk.dtypes
                else:
                    chunk = self._align_to_schema(chunk, schema_dtypes)
                total += wh.load_dataframe_copy(chunk, self.target_schema, tmp_table)
                self.log.info("  chunk %s: %s rows (running total %s)", i, len(chunk), total)

            if schema_dtypes is None:
                # The source is EMPTY. A full refresh must mirror that, otherwise
                # rows deleted at the source would live on in staging forever.
                if wh.table_exists(self.target_schema, self.target_table):
                    self.log.warning("Source returned no rows -> truncating %s.%s", self.target_schema, self.target_table)
                    wh.truncate(self.target_schema, self.target_table)
                else:
                    self.log.warning("Source returned no rows and the target does not exist; nothing to create.")
                return 0
            wh.swap_table(self.target_schema, tmp_table, self.target_table)
        except Exception:
            # Leave no half-loaded __tmp table behind; the real table is untouched.
            self.log.exception("Load failed - dropping %s.%s", self.target_schema, tmp_table)
            wh.run(f'DROP TABLE IF EXISTS {self.target_schema}."{tmp_table}"', autocommit=True)
            raise
        return total

    def _delete_insert(self, mysql: MySqlHook, wh: WarehouseHook) -> int:
        frames = list(self._iter_chunks(mysql))
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if not wh.table_exists(self.target_schema, self.target_table):
            if df.empty:
                self.log.info("Nothing to load and target does not exist yet.")
                return 0
            # Safe under parallel runs (backfills): never DROP+CREATE here.
            wh.create_table_if_missing_like_frame(df, self.target_schema, self.target_table)
        return wh.delete_insert(df, self.target_schema, self.target_table, self.delete_where)
