"""
CUSTOM SENSOR
=============

A Sensor is an operator whose job is to WAIT for a condition. You implement
`poke(context) -> bool`. Airflow calls poke() every `poke_interval` seconds
until it returns True or `timeout` is reached.

Two execution modes (try both and watch the task state in the UI!):
  * mode="poke"       - the task keeps its worker slot while sleeping between
                        pokes. Good for very short waits.
  * mode="reschedule" - after a False poke the task RELEASES its slot and goes
                        to state `up_for_reschedule`; the scheduler starts it
                        again later. Good for long waits (minutes/hours).

Other useful knobs:
  * timeout=...       - give up after N seconds
  * soft_fail=True    - on timeout mark the task SKIPPED instead of FAILED
  * exponential_backoff=True - poke less and less often
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.sdk import BaseSensorOperator

from include.elt_toolkit.config import MYSQL_CONN_ID

if TYPE_CHECKING:
    from airflow.sdk import Context


class MySqlTableReadySensor(BaseSensorOperator):
    """Wait until every table in `tables` exists in MySQL and has >= min_rows rows."""

    template_fields: Sequence[str] = ("tables", "database")
    ui_color = "#fff4d6"

    def __init__(
        self,
        *,
        tables: list[str],
        database: str = "olist",
        min_rows: int = 1,
        mysql_conn_id: str = MYSQL_CONN_ID,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.tables = tables
        self.database = database
        self.min_rows = min_rows
        self.mysql_conn_id = mysql_conn_id

    def poke(self, context: Context) -> bool:
        hook = MySqlHook(mysql_conn_id=self.mysql_conn_id)
        # 1) Do the tables exist?
        placeholders = ", ".join(["%s"] * len(self.tables))
        rows = hook.get_records(
            f"""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = %s AND table_name IN ({placeholders})
            """,
            parameters=(self.database, *self.tables),
        )
        existing = {r[0] for r in rows}
        missing = [t for t in self.tables if t not in existing]

        # 2) Do they have at least `min_rows` rows? The LIMIT keeps this cheap
        #    even on million-row tables (we never count more than min_rows).
        found: dict[str, int] = {}
        for table in existing:
            sql = f"SELECT COUNT(*) FROM (SELECT 1 FROM `{self.database}`.`{table}` LIMIT {int(self.min_rows)}) x"
            found[table] = int(hook.get_first(sql)[0])
        empty = [t for t, c in found.items() if c < self.min_rows]

        if missing or empty:
            self.log.info("Not ready yet. missing=%s empty=%s", missing, empty)
            return False
        self.log.info("All %s source tables are present and non-empty: %s", len(found), found)
        return True
