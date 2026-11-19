"""Unit tests for pure-Python parts of include/elt_toolkit (no DB needed)."""

from __future__ import annotations

import datetime
import decimal

import pandas as pd
import pytest

from include.elt_toolkit.config import SOURCE_TABLE_NAMES, SOURCE_TABLES_BY_NAME
from include.elt_toolkit.operators.mysql_to_postgres import MySqlToPostgresOperator


def test_catalogue_has_all_olist_tables():
    assert len(SOURCE_TABLE_NAMES) == 9
    assert SOURCE_TABLES_BY_NAME["geolocation"].priority_weight > SOURCE_TABLES_BY_NAME["sellers"].priority_weight


def test_operator_defaults():
    op = MySqlToPostgresOperator(task_id="t", source_table="orders")
    assert op.source_sql == "SELECT * FROM `orders`"
    assert op.target_table == "orders"
    assert op.mode == "full_refresh"


def test_operator_rejects_bad_mode():
    with pytest.raises(ValueError):
        MySqlToPostgresOperator(task_id="t", source_table="orders", mode="append")


def test_delete_insert_requires_predicate():
    with pytest.raises(ValueError):
        MySqlToPostgresOperator(task_id="t", source_table="orders", mode="delete_insert")


def test_normalize_types_converts_dates_and_decimals():
    df = pd.DataFrame(
        {
            "d": [datetime.date(2017, 11, 24), None],
            "n": [decimal.Decimal("1.50"), decimal.Decimal("2")],
            "s": ["a", "b"],
        }
    )
    out = MySqlToPostgresOperator._normalize_types(df)
    assert str(out["d"].dtype).startswith("datetime64")
    assert out["n"].dtype.kind == "f"
    assert out["s"].dtype == object


# ---------------------------------------------------------------------------
# _full_refresh behaviour, with a fake warehouse hook (no database needed)
# ---------------------------------------------------------------------------
class FakeWarehouse:
    def __init__(self, target_exists: bool = True):
        self.target_exists = target_exists
        self.calls: list[tuple] = []
        self.copied: list[pd.DataFrame] = []

    def create_table_like_frame(self, df, schema, table):
        self.calls.append(("create", table, dict(df.dtypes.astype(str))))

    def load_dataframe_copy(self, df, schema, table, conn=None):
        self.copied.append(df.copy())
        return len(df)

    def swap_table(self, schema, tmp, final):
        self.calls.append(("swap", tmp, final))

    def table_exists(self, schema, table):
        return self.target_exists

    def truncate(self, schema, table):
        self.calls.append(("truncate", table))

    def run(self, sql, autocommit=False):
        self.calls.append(("run", sql))


def _op_with_chunks(monkeypatch, chunks):
    op = MySqlToPostgresOperator(task_id="t", source_table="products")
    monkeypatch.setattr(op, "_iter_chunks", lambda mysql: iter(chunks))
    return op


def test_full_refresh_empty_source_truncates_existing_target(monkeypatch):
    op = _op_with_chunks(monkeypatch, [pd.DataFrame(columns=["a", "b"])])  # pandas' empty result
    wh = FakeWarehouse(target_exists=True)
    assert op._full_refresh(mysql=None, wh=wh) == 0
    assert ("truncate", "products") in wh.calls
    assert not any(c[0] in ("create", "swap") for c in wh.calls), "empty frame must not redefine the table"


def test_full_refresh_empty_source_without_target_creates_nothing(monkeypatch):
    op = _op_with_chunks(monkeypatch, [])
    wh = FakeWarehouse(target_exists=False)
    assert op._full_refresh(mysql=None, wh=wh) == 0
    assert wh.calls == []


def test_full_refresh_aligns_later_chunks_to_first_chunk_types(monkeypatch):
    first = pd.DataFrame({"id": ["a", "b"], "qty": [1, 2]})  # int64 -> BIGINT column
    later = pd.DataFrame({"id": ["c", "d"], "qty": [3.0, float("nan")]})  # NULL made it float64
    op = _op_with_chunks(monkeypatch, [first, later])
    wh = FakeWarehouse()
    assert op._full_refresh(mysql=None, wh=wh) == 4
    assert ("swap", "products__tmp", "products") in wh.calls
    csv = wh.copied[1].to_csv(index=False, header=False, na_rep="")
    assert csv.splitlines() == ["c,3", "d,"], "must write '3' (not '3.0') and an empty field for NULL"
