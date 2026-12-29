"""Tests for Table.append() and Table.overwrite()."""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from pyducklake import Catalog, Schema, Table
from pyducklake.expressions import AlwaysFalse, AlwaysTrue, BooleanExpression, EqualTo, GreaterThan
from pyducklake.table import ArrowCompatible
from pyducklake.transaction import _connection_in_transaction
from pyducklake.types import IntegerType, NestedField, StringType


@pytest.fixture()
def catalog(tmp_path: Path) -> Catalog:
    meta_db = str(tmp_path / "meta.duckdb")
    data_dir = str(tmp_path / "data")
    os.makedirs(data_dir, exist_ok=True)
    return Catalog("test_cat", meta_db, data_path=data_dir)


@pytest.fixture()
def table(catalog: Catalog) -> Table:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
        NestedField(field_id=3, name="value", field_type=IntegerType()),
    )
    return catalog.create_table("write_tbl", schema)


def _make_arrow_table(ids: list[int], names: list[str], values: list[int]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "name": pa.array(names, type=pa.string()),
            "value": pa.array(values, type=pa.int32()),
        }
    )


# -- Append --------------------------------------------------------------------


def test_append(table: Table) -> None:
    df = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df)
    result = table.scan().to_arrow()
    assert result.num_rows == 2


def test_append_multiple(table: Table) -> None:
    df1 = _make_arrow_table([1], ["alice"], [10])
    df2 = _make_arrow_table([2], ["bob"], [20])
    table.append(df1)
    table.append(df2)
    result = table.scan().to_arrow()
    assert result.num_rows == 2


def test_append_type_mismatch(table: Table) -> None:
    # Wrong column types - string where int expected
    bad_df = pa.table(
        {
            "id": pa.array(["not_an_int"], type=pa.string()),
            "name": pa.array(["alice"], type=pa.string()),
            "value": pa.array(["not_an_int"], type=pa.string()),
        }
    )
    with pytest.raises(Exception):
        table.append(bad_df)


# -- Overwrite -----------------------------------------------------------------


def test_overwrite_all(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    assert table.scan().count() == 2

    # Overwrite all with new data
    df2 = _make_arrow_table([3], ["carol"], [30])
    table.overwrite(df2)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [3]


def test_overwrite_with_string_filter(table: Table) -> None:
    df1 = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df1)

    # Overwrite only rows where value > 15
    df2 = _make_arrow_table([4], ["dave"], [40])
    table.overwrite(df2, overwrite_filter="value > 15")

    result = table.scan().to_arrow()
    ids = sorted(result.column("id").to_pylist())
    # Row with id=1 (value=10) should be preserved, rows 2,3 deleted, row 4 inserted
    assert ids == [1, 4]


def test_overwrite_with_expression_filter(table: Table) -> None:
    df1 = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df1)

    # Overwrite only rows where value > 15
    df2 = _make_arrow_table([4], ["dave"], [40])
    table.overwrite(df2, overwrite_filter=GreaterThan("value", 15))

    result = table.scan().to_arrow()
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 4]


def test_overwrite_empty_df_with_filter(table: Table) -> None:
    """Overwrite with empty df effectively deletes matching rows."""
    df1 = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df1)

    empty_df = _make_arrow_table([], [], [])
    table.overwrite(empty_df, overwrite_filter=GreaterThan("value", 15))

    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [1]


# -- Overwrite atomicity (#115) ------------------------------------------------


class _ArrowStreamWrapper:
    """Minimal object exposing only the Arrow PyCapsule stream interface."""

    def __init__(self, tbl: pa.Table) -> None:
        self._tbl = tbl

    def __arrow_c_stream__(self, requested_schema: object = None) -> object:
        return self._tbl.__arrow_c_stream__(requested_schema)  # type: ignore[no-untyped-call]


def _arrow_cast_failure() -> ArrowCompatible:
    # "id" cannot be cast to INTEGER: the DELETE succeeds, the INSERT fails.
    return pa.table({"id": ["not_an_int"], "name": ["x"], "value": pa.array([1], type=pa.int32())})


def _arrow_not_null_failure() -> ArrowCompatible:
    # "id" is a required column: the DELETE succeeds, the INSERT fails.
    return pa.table(
        {
            "id": pa.array([None], type=pa.int32()),
            "name": ["x"],
            "value": pa.array([1], type=pa.int32()),
        }
    )


def _polars_cast_failure() -> ArrowCompatible:
    import polars as pl

    df: ArrowCompatible = pl.DataFrame({"id": ["not_an_int"], "name": ["x"], "value": [1]})
    return df


def _polars_not_null_failure() -> ArrowCompatible:
    import polars as pl

    df: ArrowCompatible = pl.DataFrame(
        {"id": pl.Series([None], dtype=pl.Int32), "name": ["x"], "value": pl.Series([1], dtype=pl.Int32)}
    )
    return df


_FAILING_SOURCES: dict[str, Callable[[], ArrowCompatible]] = {
    "arrow-cast": _arrow_cast_failure,
    "arrow-not-null": _arrow_not_null_failure,
    "polars-cast": _polars_cast_failure,
    "polars-not-null": _polars_not_null_failure,
    "pycapsule-cast": lambda: _ArrowStreamWrapper(_arrow_cast_failure()),  # type: ignore[arg-type]
    "pycapsule-not-null": lambda: _ArrowStreamWrapper(_arrow_not_null_failure()),  # type: ignore[arg-type]
}

_OVERWRITE_FILTERS: dict[str, BooleanExpression | str | None] = {
    "default": None,
    "always-true": AlwaysTrue(),
    "always-false": AlwaysFalse(),
    "string": "value > 15",
    "expression": GreaterThan("value", 15),
}


def _overwrite(table: Table, df: ArrowCompatible, overwrite_filter: BooleanExpression | str | None) -> None:
    if overwrite_filter is None:
        table.overwrite(df)
    else:
        table.overwrite(df, overwrite_filter=overwrite_filter)


def _rows(table: Table) -> list[tuple[object, ...]]:
    result = table.scan().to_arrow()
    rows = zip(*(result.column(name).to_pylist() for name in ("id", "name", "value")), strict=True)
    return sorted(rows, key=lambda row: str(row))


@pytest.mark.parametrize("operation", ["append", "reader", "iterator", "overwrite"])
@pytest.mark.parametrize("sorted_table", [False, True])
def test_write_maps_reordered_columns_by_name(table: Table, operation: str, sorted_table: bool) -> None:
    """Swapping the two integer columns must not swap their values (#153)."""
    if sorted_table:
        table.update_sort_order().add_field("id").commit()
    data = _make_arrow_table([2, 1], ["bob", "alice"], [20, 10])
    source = data.select(["value", "name", "id"]).rename_columns(["VALUE", "name", "Id"])
    if operation == "append":
        table.append(source)
    elif operation == "reader":
        table.append_batches(source.to_reader(max_chunksize=1))
    elif operation == "iterator":
        table.append_batches(iter(source.to_batches(max_chunksize=1)), schema=source.schema)
    else:
        table.append(_make_arrow_table([3], ["old"], [30]))
        table.overwrite(source)
    assert _rows(table) == [(1, "alice", 10), (2, "bob", 20)]


def test_append_uses_live_column_names_after_rename(catalog: Catalog, table: Table) -> None:
    catalog.connection.execute(f'ALTER TABLE {table.fully_qualified_name} RENAME COLUMN value TO "the ""score"""')
    table.append(pa.table({'the "score"': [42], "name": ["alice"], "id": [1]}))
    assert table.scan().to_arrow().to_pylist() == [{"id": 1, "name": "alice", 'the "score"': 42}]


def test_append_batches_rejects_duplicate_names_before_reading(table: Table) -> None:
    source = _make_arrow_table([1], ["alice"], [10]).rename_columns(["id", "name", "ID"])
    reader = source.to_reader()
    with pytest.raises(duckdb.BinderException, match="duplicate.*'ID'"):
        table.append_batches(reader)
    assert reader.read_next_batch().equals(source.to_batches()[0])
    assert table.scan().count() == 0


@pytest.mark.parametrize("filter_name", list(_OVERWRITE_FILTERS))
@pytest.mark.parametrize("source_name", list(_FAILING_SOURCES))
def test_overwrite_failed_insert_leaves_table_unchanged(table: Table, source_name: str, filter_name: str) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    before = _rows(table)
    snapshots_before = len(table.snapshots())
    conn = table.catalog.connection

    with pytest.raises((duckdb.ConversionException, duckdb.ConstraintException)):
        _overwrite(table, _FAILING_SOURCES[source_name](), _OVERWRITE_FILTERS[filter_name])

    assert _rows(table) == before
    assert len(table.snapshots()) == snapshots_before
    assert _connection_in_transaction(conn) is False
    # The catalog stays usable for the next overwrite.
    table.overwrite(_make_arrow_table([4], ["dave"], [40]))
    assert _rows(table) == [(4, "dave", 40)]


@pytest.mark.parametrize(
    "overwrite_filter",
    [None, AlwaysTrue(), "value > 15", GreaterThan("value", 15)],
    ids=["default", "always-true", "string", "expression"],
)
def test_overwrite_creates_one_snapshot(table: Table, overwrite_filter: BooleanExpression | str | None) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    snapshots_before = len(table.snapshots())

    _overwrite(table, _make_arrow_table([4], ["dave"], [40]), overwrite_filter)

    assert len(table.snapshots()) == snapshots_before + 1


class _ConflictOnCommit:
    """Connection proxy that commits a conflicting statement on another cursor just before COMMIT."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, conflicting_sql: str) -> None:
        self._conn = conn
        self._conflicting_sql: str | None = conflicting_sql

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        if sql.strip().upper() == "COMMIT" and self._conflicting_sql is not None:
            self._conn.cursor().execute(self._conflicting_sql)
            self._conflicting_sql = None
        return self._conn.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def test_overwrite_failed_commit_leaves_table_unchanged(
    catalog: Catalog, table: Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    real_conn = catalog.connection
    proxy = _ConflictOnCommit(real_conn, f"DELETE FROM {table.fully_qualified_name} WHERE id = 1")
    monkeypatch.setattr(catalog, "_conn", proxy)

    with pytest.raises(duckdb.TransactionException, match="conflict"):
        table.overwrite(_make_arrow_table([4], ["dave"], [40]))

    monkeypatch.setattr(catalog, "_conn", real_conn)
    # Only the concurrent delete landed; none of the overwrite did.
    assert _rows(table) == [(2, "bob", 20), (3, "carol", 30)]
    assert _connection_in_transaction(real_conn) is False
    table.overwrite(_make_arrow_table([4], ["dave"], [40]))
    assert _rows(table) == [(4, "dave", 40)]


def test_overwrite_joins_caller_transaction(catalog: Catalog, table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["alice", "bob"], [10, 20]))
    txn = catalog.begin_transaction()

    table.overwrite(_make_arrow_table([3], ["carol"], [30]))

    # overwrite() neither committed nor ended the caller's transaction.
    assert txn.is_active is True
    assert _connection_in_transaction(catalog.connection) is True
    txn.rollback()
    assert _rows(table) == [(1, "alice", 10), (2, "bob", 20)]


def test_overwrite_joins_user_begin(catalog: Catalog, table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["alice", "bob"], [10, 20]))
    conn = catalog.connection
    conn.execute("BEGIN TRANSACTION")

    table.overwrite(_make_arrow_table([3], ["carol"], [30]), overwrite_filter="id = 1")

    assert _connection_in_transaction(conn) is True
    conn.execute("ROLLBACK")
    assert _rows(table) == [(1, "alice", 10), (2, "bob", 20)]


def test_overwrite_in_caller_transaction_is_one_snapshot_with_other_writes(catalog: Catalog, table: Table) -> None:
    table.append(_make_arrow_table([1], ["alice"], [10]))
    snapshots_before = len(table.snapshots())

    with catalog.begin_transaction():
        table.overwrite(_make_arrow_table([2], ["bob"], [20]))
        table.append(_make_arrow_table([3], ["carol"], [30]))

    assert len(table.snapshots()) == snapshots_before + 1
    assert _rows(table) == [(2, "bob", 20), (3, "carol", 30)]


def test_overwrite_failed_insert_aborts_caller_transaction(catalog: Catalog, table: Table) -> None:
    """The original error propagates; the caller's transaction is left open but aborted."""
    table.append(_make_arrow_table([1, 2], ["alice", "bob"], [10, 20]))
    txn = catalog.begin_transaction()
    table.append(_make_arrow_table([3], ["carol"], [30]))

    with pytest.raises(duckdb.ConstraintException) as excinfo:
        table.overwrite(_arrow_not_null_failure())

    assert any("must be rolled back" in note for note in excinfo.value.__notes__)
    assert txn.is_active is True
    with pytest.raises(duckdb.TransactionException, match="aborted"):
        table.append(_make_arrow_table([4], ["dave"], [40]))
    txn.rollback()
    assert _rows(table) == [(1, "alice", 10), (2, "bob", 20)]


def test_overwrite_failed_insert_then_caller_commit_keeps_nothing(catalog: Catalog, table: Table) -> None:
    """Pins DuckDB behaviour: COMMIT of an aborted transaction rolls it back without raising."""
    table.append(_make_arrow_table([1, 2], ["alice", "bob"], [10, 20]))
    txn = catalog.begin_transaction()
    table.append(_make_arrow_table([3], ["carol"], [30]))

    with pytest.raises(duckdb.ConstraintException):
        table.overwrite(_arrow_not_null_failure())
    txn.commit()

    assert _connection_in_transaction(catalog.connection) is False
    assert _rows(table) == [(1, "alice", 10), (2, "bob", 20)]


# A binder error does not abort an enclosing transaction, so it must be raised
# before the DELETE runs; otherwise a caller that commits keeps the DELETE alone.
_BINDER_FAILURES: dict[str, pa.Table] = {
    "extra-column": pa.table(
        {
            "id": pa.array([9], type=pa.int32()),
            "name": ["x"],
            "value": pa.array([1], type=pa.int32()),
            "extra": pa.array([1], type=pa.int32()),
        }
    ),
    "missing-column": pa.table({"id": pa.array([9], type=pa.int32()), "name": ["x"]}),
    "wrong-column-name": pa.table(
        {"id": pa.array([9], type=pa.int32()), "nm": ["x"], "value": pa.array([1], type=pa.int32())}
    ),
}

_BINDER_CASES = [
    ("extra-column", False),
    ("extra-column", True),
    ("missing-column", False),
    ("missing-column", True),
    ("wrong-column-name", False),
    ("wrong-column-name", True),
]


@pytest.mark.parametrize("context", ["none", "transaction", "user-begin"])
@pytest.mark.parametrize(
    ("source_name", "sorted_table"),
    _BINDER_CASES,
    ids=[f"{name}-{'sorted' if s else 'unsorted'}" for name, s in _BINDER_CASES],
)
def test_overwrite_binder_error_leaves_table_and_caller_transaction_intact(
    catalog: Catalog, table: Table, source_name: str, sorted_table: bool, context: str
) -> None:
    if sorted_table:
        table.update_sort_order().add_field("name").commit()
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    snapshots_before = len(table.snapshots())
    conn = catalog.connection
    txn = None
    if context == "transaction":
        txn = catalog.begin_transaction()
    elif context == "user-begin":
        conn.execute("BEGIN TRANSACTION")
    if context != "none":
        table.append(_make_arrow_table([4], ["dave"], [40]))
    expected = _rows(table)

    with pytest.raises(duckdb.BinderException):
        table.overwrite(_BINDER_FAILURES[source_name])

    # Read inside the caller's transaction, if any: the DELETE never ran.
    assert _rows(table) == expected
    if context == "none":
        assert _connection_in_transaction(conn) is False
        assert len(table.snapshots()) == snapshots_before
    else:
        # The caller's transaction is still usable, and committing it keeps
        # the previous rows plus the caller's own earlier write.
        assert _connection_in_transaction(conn) is True
        assert conn.execute("SELECT 1").fetchall() == [(1,)]
        if txn is not None:
            txn.commit()
        else:
            conn.execute("COMMIT")
    assert _rows(table) == expected


@pytest.mark.parametrize(
    "bad_filter", ['"no_such_column" > 1', GreaterThan("no_such_column", 1)], ids=["string", "expression"]
)
def test_overwrite_failed_delete_leaves_table_unchanged(table: Table, bad_filter: BooleanExpression | str) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    before = _rows(table)

    with pytest.raises(duckdb.BinderException):
        table.overwrite(_make_arrow_table([4], ["dave"], [40]), overwrite_filter=bad_filter)

    assert _rows(table) == before
    assert _connection_in_transaction(table.catalog.connection) is False


class _InterruptOnInsert:
    """Connection proxy that raises KeyboardInterrupt instead of running an INSERT."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        if sql.startswith("INSERT"):
            raise KeyboardInterrupt
        return self._conn.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def test_overwrite_keyboard_interrupt_rolls_back(
    catalog: Catalog, table: Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    before = _rows(table)
    real_conn = catalog.connection
    monkeypatch.setattr(catalog, "_conn", _InterruptOnInsert(real_conn))

    with pytest.raises(KeyboardInterrupt):
        table.overwrite(_make_arrow_table([4], ["dave"], [40]))

    monkeypatch.setattr(catalog, "_conn", real_conn)
    assert _rows(table) == before
    assert _connection_in_transaction(real_conn) is False


class _FailingUnregister:
    """Connection proxy whose ``unregister`` raises without unregistering."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, error: BaseException) -> None:
        self._conn = conn
        self._error = error

    def unregister(self, name: str) -> duckdb.DuckDBPyConnection:
        raise self._error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def test_overwrite_unregister_failure_keeps_insert_error(
    catalog: Catalog, table: Table, monkeypatch: pytest.MonkeyPatch
) -> None:
    table.append(_make_arrow_table([1], ["alice"], [10]))
    before = _rows(table)
    real_conn = catalog.connection
    monkeypatch.setattr(catalog, "_conn", _FailingUnregister(real_conn, duckdb.ConnectionException("injected")))
    null_id = pa.table(
        {
            "id": pa.array([None], type=pa.int32()),
            "name": pa.array(["bob"], type=pa.string()),
            "value": pa.array([20], type=pa.int32()),
        }
    )

    with pytest.raises(duckdb.ConstraintException) as excinfo:
        table.overwrite(null_id)

    monkeypatch.setattr(catalog, "_conn", real_conn)
    assert any("Unregistering the source view also failed" in note for note in excinfo.value.__notes__)
    assert _rows(table) == before
    assert _connection_in_transaction(real_conn) is False


@pytest.mark.parametrize("layout", ["sorted", "partitioned"])
def test_overwrite_failed_insert_on_sorted_or_partitioned_table(table: Table, layout: str) -> None:
    if layout == "sorted":
        table.update_sort_order().add_field("name").commit()
    else:
        table.update_spec().add_field("value").commit()
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))
    before = _rows(table)
    snapshots_before = len(table.snapshots())

    with pytest.raises(duckdb.ConstraintException):
        table.overwrite(_arrow_not_null_failure(), overwrite_filter="value > 15")

    assert _rows(table) == before
    assert len(table.snapshots()) == snapshots_before
    assert _connection_in_transaction(table.catalog.connection) is False


# -- Round-trip ----------------------------------------------------------------


def test_overwrite_rollback_on_error(table: Table) -> None:
    """Overwrite rolls back if the INSERT fails when wrapped in a transaction."""
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    assert table.scan().count() == 2

    # Attempt overwrite with type-mismatched data inside an explicit transaction.
    # overwrite() joins the caller's transaction, which rolls back on exit.
    bad_df = pa.table(
        {
            "id": pa.array(["not_an_int"], type=pa.string()),
            "name": pa.array(["carol"], type=pa.string()),
            "value": pa.array(["bad"], type=pa.string()),
        }
    )
    with pytest.raises(Exception):
        with table.catalog.begin_transaction():
            table.overwrite(bad_df)

    # Original data should still be intact
    result = table.scan().to_arrow()
    assert result.num_rows == 2
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 2]


def test_append_then_scan(table: Table) -> None:
    df = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df)

    # Scan with filter
    result = table.scan().filter(EqualTo("name", "bob")).to_arrow()
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [2]


# -- P1 tests -----------------------------------------------------------------


def test_append_wrong_column_count_raises(table: Table) -> None:
    bad_df = pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "name": pa.array(["alice"], type=pa.string()),
            "value": pa.array([10], type=pa.int32()),
            "extra": pa.array([99], type=pa.int32()),
        }
    )
    with pytest.raises(Exception):
        table.append(bad_df)


def test_append_wrong_column_names_raises(table: Table) -> None:
    bad_df = pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "wrong_name": pa.array(["alice"], type=pa.string()),
            "value": pa.array([10], type=pa.int32()),
        }
    )
    with pytest.raises(duckdb.BinderException, match="not in table.*'wrong_name'"):
        table.append(bad_df)
    assert table.scan().count() == 0


def test_append_empty_table_succeeds(table: Table) -> None:
    empty_df = _make_arrow_table([], [], [])
    table.append(empty_df)
    result = table.scan().to_arrow()
    assert result.num_rows == 0


def test_upsert_with_null_in_join_col(catalog: Catalog) -> None:
    """A NULL join key never matches, so upsert rejects it instead of inserting a new copy every time (#120)."""
    # Use a table where id is nullable (required=False)
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType()),
        NestedField(field_id=2, name="name", field_type=StringType()),
        NestedField(field_id=3, name="value", field_type=IntegerType()),
    )
    tbl = catalog.create_table("nullable_id_tbl", schema)

    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    tbl.append(df1)

    # Upsert with NULL in join col — both rows have NULL id
    upsert_df = pa.table(
        {
            "id": pa.array([None, None], type=pa.int32()),
            "name": pa.array(["null_a", "null_b"], type=pa.string()),
            "value": pa.array([77, 88], type=pa.int32()),
        }
    )
    with pytest.raises(ValueError, match="NULL in join column"):
        tbl.upsert(upsert_df, join_cols=["id"])
    assert tbl.scan().count() == 2


def test_overwrite_always_false_filter(table: Table) -> None:
    from pyducklake.expressions import AlwaysFalse

    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)

    # Overwrite with AlwaysFalse — nothing should be deleted, new data inserted
    df2 = _make_arrow_table([3], ["carol"], [30])
    table.overwrite(df2, overwrite_filter=AlwaysFalse())

    result = table.scan().to_arrow()
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 2, 3]


def test_append_cleanup_on_error(table: Table) -> None:
    """Verify temp view is unregistered even if INSERT fails."""
    bad_df = pa.table(
        {
            "wrong_col_a": pa.array(["not_int"], type=pa.string()),
            "wrong_col_b": pa.array(["not_int"], type=pa.string()),
            "wrong_col_c": pa.array(["not_int"], type=pa.string()),
            "wrong_col_d": pa.array(["not_int"], type=pa.string()),
        }
    )
    with pytest.raises(Exception):
        table.append(bad_df)

    # Subsequent append should work (temp view name not leaked)
    good_df = _make_arrow_table([1], ["alice"], [10])
    table.append(good_df)
    assert table.scan().count() == 1


def test_overwrite_cleanup_on_error(table: Table) -> None:
    """Verify temp view is unregistered even if overwrite fails."""
    df1 = _make_arrow_table([1], ["alice"], [10])
    table.append(df1)

    bad_df = pa.table(
        {
            "wrong": pa.array(["not_int"], type=pa.string()),
        }
    )
    with pytest.raises(Exception):
        with table.catalog.begin_transaction():
            table.overwrite(bad_df)

    # Subsequent overwrite should work
    df2 = _make_arrow_table([2], ["bob"], [20])
    table.overwrite(df2)
    assert table.scan().count() == 1


def test_overwrite_with_equal_to_filter(table: Table) -> None:
    """Overwrite with EqualTo filter."""
    df1 = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df1)

    df2 = _make_arrow_table([4], ["dave"], [40])
    table.overwrite(df2, overwrite_filter=EqualTo("name", "bob"))

    result = table.scan().to_arrow()
    names = sorted(result.column("name").to_pylist())
    assert names == ["alice", "carol", "dave"]


# -- PyCapsule / Arrow C Stream Interface -------------------------------------


def test_append_polars_dataframe(table: Table) -> None:
    """Polars DataFrames implement __arrow_c_stream__ and should work directly."""
    import polars as pl

    pdf = pl.DataFrame({"id": [1, 2], "name": ["alice", "bob"], "value": [10, 20]})
    table.append(pdf)
    result = table.scan().to_arrow()
    assert result.num_rows == 2


def test_overwrite_polars_dataframe(table: Table) -> None:
    import polars as pl

    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)

    pdf = pl.DataFrame({"id": [3], "name": ["carol"], "value": [30]})
    table.overwrite(pdf)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [3]


def test_upsert_polars_dataframe(table: Table) -> None:
    import polars as pl

    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)

    pdf = pl.DataFrame({"id": [2, 3], "name": ["bob_updated", "carol"], "value": [25, 30]})
    result = table.upsert(pdf, join_cols=["id"])
    assert result.rows_updated == 1
    assert result.rows_inserted == 1
    assert table.scan().count() == 3


def test_append_arrow_record_batch_reader(table: Table) -> None:
    """RecordBatchReader implements __arrow_c_stream__."""
    batch = pa.record_batch(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "name": pa.array(["alice", "bob"], type=pa.string()),
            "value": pa.array([10, 20], type=pa.int32()),
        }
    )
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    table.append(reader)
    result = table.scan().to_arrow()
    assert result.num_rows == 2


def test_append_invalid_type_raises(table: Table) -> None:
    with pytest.raises(TypeError, match="Expected pyarrow.Table or object implementing __arrow_c_stream__"):
        table.append("not a table")  # type: ignore[arg-type]


def test_append_pycapsule_round_trip(table: Table) -> None:
    """Append via PyCapsule interface and read back to verify data integrity."""
    import polars as pl

    pdf = pl.DataFrame(
        {
            "id": [10, 20, 30],
            "name": ["x", "y", "z"],
            "value": [100, 200, 300],
        }
    )
    table.append(pdf)
    result = table.scan().to_arrow()
    assert result.num_rows == 3
    assert sorted(result.column("id").to_pylist()) == [10, 20, 30]
    assert sorted(result.column("name").to_pylist()) == ["x", "y", "z"]
    assert sorted(result.column("value").to_pylist()) == [100, 200, 300]


# -- Streaming Writes (append_batches) ----------------------------------------


def test_append_batches_from_reader(table: Table) -> None:
    batch = pa.record_batch(
        {
            "id": pa.array([1, 2], type=pa.int32()),
            "name": pa.array(["alice", "bob"], type=pa.string()),
            "value": pa.array([10, 20], type=pa.int32()),
        }
    )
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    table.append_batches(reader)
    result = table.scan().to_arrow()
    assert result.num_rows == 2


def test_append_batches_from_iterator(table: Table) -> None:
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("name", pa.string()),
            pa.field("value", pa.int32()),
        ]
    )
    batches = [
        pa.record_batch(
            {"id": [1], "name": ["alice"], "value": [10]},
            schema=arrow_schema,
        ),
        pa.record_batch(
            {"id": [2], "name": ["bob"], "value": [20]},
            schema=arrow_schema,
        ),
    ]
    table.append_batches(iter(batches), schema=arrow_schema)
    result = table.scan().to_arrow()
    assert result.num_rows == 2


def test_append_batches_iterator_no_schema_raises(table: Table) -> None:
    batch = pa.record_batch(
        {
            "id": pa.array([1], type=pa.int32()),
            "name": pa.array(["alice"], type=pa.string()),
            "value": pa.array([10], type=pa.int32()),
        }
    )
    with pytest.raises(ValueError, match="schema is required"):
        table.append_batches(iter([batch]))


def test_append_batches_empty_reader(table: Table) -> None:
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("name", pa.string()),
            pa.field("value", pa.int32()),
        ]
    )
    reader = pa.RecordBatchReader.from_batches(arrow_schema, [])
    table.append_batches(reader)
    result = table.scan().to_arrow()
    assert result.num_rows == 0


def test_append_batches_multiple_batches(table: Table) -> None:
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int32()),
            pa.field("name", pa.string()),
            pa.field("value", pa.int32()),
        ]
    )
    batches = [
        pa.record_batch({"id": [i], "name": [f"name_{i}"], "value": [i * 10]}, schema=arrow_schema) for i in range(1, 6)
    ]
    reader = pa.RecordBatchReader.from_batches(arrow_schema, batches)
    table.append_batches(reader)
    result = table.scan().to_arrow()
    assert result.num_rows == 5


def test_append_batches_preserves_existing_data(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    assert table.scan().count() == 2

    batch = pa.record_batch(
        {
            "id": pa.array([3, 4], type=pa.int32()),
            "name": pa.array(["carol", "dave"], type=pa.string()),
            "value": pa.array([30, 40], type=pa.int32()),
        }
    )
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    table.append_batches(reader)
    result = table.scan().to_arrow()
    assert result.num_rows == 4
    assert sorted(result.column("id").to_pylist()) == [1, 2, 3, 4]


# -- P1: append_batches error handling ----------------------------------------


def test_append_batches_type_mismatch_raises(table: Table) -> None:
    """append_batches with wrong types raises error."""
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.string()),  # wrong type — table expects int32
            pa.field("name", pa.string()),
            pa.field("value", pa.string()),
        ]
    )
    batch = pa.record_batch(
        {"id": ["not_int"], "name": ["alice"], "value": ["not_int"]},
        schema=arrow_schema,
    )
    reader = pa.RecordBatchReader.from_batches(arrow_schema, [batch])
    with pytest.raises(Exception):
        table.append_batches(reader)


def test_append_batches_cleanup_on_error(table: Table) -> None:
    """Temp view is cleaned up even if INSERT fails."""
    arrow_schema = pa.schema(
        [
            pa.field("wrong_a", pa.string()),
            pa.field("wrong_b", pa.string()),
            pa.field("wrong_c", pa.string()),
            pa.field("wrong_d", pa.string()),
        ]
    )
    batch = pa.record_batch(
        {"wrong_a": ["x"], "wrong_b": ["y"], "wrong_c": ["z"], "wrong_d": ["w"]},
        schema=arrow_schema,
    )
    reader = pa.RecordBatchReader.from_batches(arrow_schema, [batch])
    with pytest.raises(Exception):
        table.append_batches(reader)

    # Subsequent operation should work (temp name not leaked)
    good_df = _make_arrow_table([1], ["alice"], [10])
    table.append(good_df)
    assert table.scan().count() == 1


# -- P1: _to_arrow_table with custom PyCapsule object -------------------------


def test_to_arrow_table_custom_pycapsule(table: Table) -> None:
    """Object implementing __arrow_c_stream__ works."""

    class MockArrowExportable:
        def __init__(self, tbl: pa.Table) -> None:
            self._tbl = tbl

        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            return self._tbl.__arrow_c_stream__(requested_schema)

    mock_obj = MockArrowExportable(
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "name": pa.array(["alice", "bob"], type=pa.string()),
                "value": pa.array([10, 20], type=pa.int32()),
            }
        )
    )
    table.append(mock_obj)
    result = table.scan().to_arrow()
    assert result.num_rows == 2
    assert sorted(result.column("id").to_pylist()) == [1, 2]


def test_upsert_with_custom_pycapsule(table: Table) -> None:
    """Upsert with an object implementing __arrow_c_stream__."""
    table.append(_make_arrow_table([1], ["alice"], [10]))

    class MockArrowExportable:
        def __init__(self, tbl: pa.Table) -> None:
            self._tbl = tbl

        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            return self._tbl.__arrow_c_stream__(requested_schema)

    mock_obj = MockArrowExportable(
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "name": pa.array(["alice_v2", "bob"], type=pa.string()),
                "value": pa.array([99, 20], type=pa.int32()),
            }
        )
    )
    result = table.upsert(mock_obj, join_cols=["id"])
    assert result.rows_updated == 1
    assert result.rows_inserted == 1
    assert table.scan().count() == 2


def test_overwrite_with_custom_pycapsule(table: Table) -> None:
    """Overwrite with an object implementing __arrow_c_stream__."""
    table.append(_make_arrow_table([1, 2], ["alice", "bob"], [10, 20]))

    class MockArrowExportable:
        def __init__(self, tbl: pa.Table) -> None:
            self._tbl = tbl

        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            return self._tbl.__arrow_c_stream__(requested_schema)

    mock_obj = MockArrowExportable(
        pa.table(
            {
                "id": pa.array([3], type=pa.int32()),
                "name": pa.array(["carol"], type=pa.string()),
                "value": pa.array([30], type=pa.int32()),
            }
        )
    )
    table.overwrite(mock_obj)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [3]
