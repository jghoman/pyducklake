"""Tests for pyducklake.transaction.Transaction."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType
from typing import Any, cast

import duckdb
import pyarrow as pa
import pytest

from pyducklake import Catalog, DucklakeError, Schema, Table, TransactionAlreadyActiveError
from pyducklake.expressions import EqualTo
from pyducklake.transaction import _connection_in_transaction, join_or_begin_transaction
from pyducklake.types import IntegerType, NestedField, StringType


@pytest.fixture()
def catalog(tmp_path: Path) -> Catalog:
    meta_db = str(tmp_path / "meta.duckdb")
    data_dir = str(tmp_path / "data")
    os.makedirs(data_dir, exist_ok=True)
    return Catalog("test_cat", meta_db, data_path=data_dir)


@pytest.fixture()
def simple_schema() -> Schema:
    return Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
        NestedField(field_id=3, name="value", field_type=IntegerType()),
    )


@pytest.fixture()
def table(catalog: Catalog, simple_schema: Schema) -> Table:
    return catalog.create_table("txn_tbl", simple_schema)


def _make_df(ids: list[int], names: list[str], values: list[int]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "name": pa.array(names, type=pa.string()),
            "value": pa.array(values, type=pa.int32()),
        }
    )


# ---------------------------------------------------------------------------


def test_transaction_commit(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    tbl = txn.load_table("txn_tbl")
    tbl.append(_make_df([1], ["alice"], [10]))
    txn.commit()

    assert table.scan().count() == 1


def test_transaction_rollback(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    tbl = txn.load_table("txn_tbl")
    tbl.append(_make_df([1], ["alice"], [10]))
    txn.rollback()

    assert table.scan().count() == 0


def test_transaction_context_manager_commit(catalog: Catalog, table: Table) -> None:
    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.append(_make_df([1], ["alice"], [10]))

    assert table.scan().count() == 1


def test_transaction_context_manager_rollback(catalog: Catalog, table: Table) -> None:
    with pytest.raises(RuntimeError):
        with catalog.begin_transaction() as txn:
            tbl = txn.load_table("txn_tbl")
            tbl.append(_make_df([1], ["alice"], [10]))
            raise RuntimeError("force rollback")

    assert table.scan().count() == 0


def test_transaction_multi_table(catalog: Catalog, simple_schema: Schema, table: Table) -> None:
    table2 = catalog.create_table("txn_tbl2", simple_schema)

    with catalog.begin_transaction() as txn:
        t1 = txn.load_table("txn_tbl")
        t1.append(_make_df([1], ["alice"], [10]))

        t2 = txn.load_table("txn_tbl2")
        t2.append(_make_df([2], ["bob"], [20]))

    assert table.scan().count() == 1
    assert table2.scan().count() == 1


def test_transaction_multi_table_rollback(catalog: Catalog, simple_schema: Schema, table: Table) -> None:
    table2 = catalog.create_table("txn_tbl2", simple_schema)

    txn = catalog.begin_transaction()
    t1 = txn.load_table("txn_tbl")
    t1.append(_make_df([1], ["alice"], [10]))
    t2 = txn.load_table("txn_tbl2")
    t2.append(_make_df([2], ["bob"], [20]))
    txn.rollback()

    assert table.scan().count() == 0
    assert table2.scan().count() == 0


def test_transaction_delete_in_txn(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.delete(EqualTo("name", "bob"))

    result = table.scan().to_arrow()
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 3]


def test_transaction_overwrite_in_txn(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2], ["alice", "bob"], [10, 20]))

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.overwrite(_make_df([3], ["carol"], [30]))

    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("id").to_pylist() == [3]


def test_transaction_double_commit_raises(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    txn.commit()

    with pytest.raises(DucklakeError, match="already finalized"):
        txn.commit()


def test_transaction_commit_then_rollback_raises(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    txn.commit()

    with pytest.raises(DucklakeError, match="already finalized"):
        txn.rollback()


def test_transaction_is_active(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    assert txn.is_active is True

    txn.commit()
    assert txn.is_active is False


# -- Phase 2: additional transaction tests ------------------------------------


def test_transaction_rollback_then_commit_raises(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    txn.rollback()

    with pytest.raises(DucklakeError, match="already finalized"):
        txn.commit()


def test_transaction_double_rollback_raises(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    txn.rollback()

    with pytest.raises(DucklakeError, match="already finalized"):
        txn.rollback()


def test_transaction_is_active_after_rollback(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    assert txn.is_active is True

    txn.rollback()
    assert txn.is_active is False


# -- Guard against an already-open transaction (#127) -------------------------


def test_connection_in_transaction_tracks_connection_state(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    assert _connection_in_transaction(conn) is False

    conn.execute("BEGIN TRANSACTION")
    assert _connection_in_transaction(conn) is True
    # Asking must not disturb the open transaction.
    assert _connection_in_transaction(conn) is True
    conn.execute("COMMIT")

    assert _connection_in_transaction(conn) is False


def test_connection_in_transaction_true_for_aborted_transaction(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    conn.execute("BEGIN TRANSACTION")
    with pytest.raises(duckdb.Error):
        conn.execute("SELECT error('boom')")

    assert _connection_in_transaction(conn) is True
    conn.execute("ROLLBACK")
    assert _connection_in_transaction(conn) is False


@contextmanager
def _using_catalog(catalog: Catalog) -> Iterator[None]:
    """Make the DuckLake catalog the connection's default database, then restore it."""
    conn = catalog.connection
    row = conn.execute("SELECT current_database()").fetchone()
    assert row is not None
    previous = str(row[0])
    conn.execute(f'USE "{catalog.name}"')
    try:
        yield
    finally:
        conn.execute(f'USE "{previous}"')


def test_transaction_guard_under_use_catalog_outside_transaction(catalog: Catalog, table: Table) -> None:
    with _using_catalog(catalog):
        assert _connection_in_transaction(catalog.connection) is False
        with catalog.begin_transaction() as txn:
            txn.load_table("txn_tbl").append(_make_df([1], ["alice"], [10]))
    assert table.scan().count() == 1


def test_transaction_guard_under_use_catalog_inside_user_begin(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    with _using_catalog(catalog):
        conn.execute("BEGIN TRANSACTION")
        conn.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (1, 'alice', 10)")
        assert _connection_in_transaction(conn) is True
        with pytest.raises(TransactionAlreadyActiveError):
            catalog.begin_transaction()
        # Probing must not have aborted the open transaction.
        conn.execute("COMMIT")
    assert table.scan().count() == 1


def test_transaction_already_active_error_is_ducklake_error() -> None:
    assert issubclass(TransactionAlreadyActiveError, DucklakeError)


def test_transaction_nested_raises_and_outer_survives(catalog: Catalog, table: Table) -> None:
    outer = catalog.begin_transaction()
    outer.load_table("txn_tbl").append(_make_df([1], ["alice"], [10]))

    with pytest.raises(TransactionAlreadyActiveError, match="already open"):
        catalog.begin_transaction()

    # The failed nested begin must not have aborted the outer transaction.
    outer.commit()
    assert table.scan().count() == 1


def test_transaction_nested_context_manager_raises(catalog: Catalog, table: Table) -> None:
    with catalog.begin_transaction() as outer:
        outer.load_table("txn_tbl").append(_make_df([1], ["alice"], [10]))
        with pytest.raises(TransactionAlreadyActiveError):
            with catalog.begin_transaction():
                pass  # pragma: no cover

    assert table.scan().count() == 1


def test_transaction_inside_user_begin_raises(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    conn.execute("BEGIN TRANSACTION")
    table.append(_make_df([1], ["alice"], [10]))

    with pytest.raises(TransactionAlreadyActiveError, match="already open"):
        catalog.begin_transaction()

    # The user's transaction is still usable and commits its work.
    conn.execute("COMMIT")
    assert table.scan().count() == 1


def test_transaction_inside_aborted_user_transaction_raises(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    conn.execute("BEGIN TRANSACTION")
    with pytest.raises(duckdb.Error):
        conn.execute("SELECT error('boom')")

    with pytest.raises(TransactionAlreadyActiveError):
        catalog.begin_transaction()
    conn.execute("ROLLBACK")


def test_transaction_begin_allowed_after_commit(catalog: Catalog, table: Table) -> None:
    catalog.begin_transaction().commit()
    txn = catalog.begin_transaction()
    assert txn.is_active is True
    txn.rollback()


def test_transaction_begin_allowed_after_rollback(catalog: Catalog, table: Table) -> None:
    catalog.begin_transaction().rollback()
    txn = catalog.begin_transaction()
    assert txn.is_active is True
    txn.rollback()


def test_transaction_begin_allowed_after_context_manager_exception(catalog: Catalog, table: Table) -> None:
    with pytest.raises(RuntimeError):
        with catalog.begin_transaction():
            raise RuntimeError("boom")

    with catalog.begin_transaction() as txn:
        txn.load_table("txn_tbl").append(_make_df([1], ["alice"], [10]))
    assert table.scan().count() == 1


def test_transaction_begin_allowed_after_failed_commit(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    txn.load_table("txn_tbl").append(_make_df([1], ["alice"], [10]))
    # A concurrent schema change on another cursor makes the commit conflict.
    catalog.connection.cursor().execute(f"ALTER TABLE {table.fully_qualified_name} ADD COLUMN extra INTEGER")
    with pytest.raises(duckdb.TransactionException):
        txn.commit()

    # DuckDB ends the transaction on a failed COMMIT, so the connection is free.
    assert _connection_in_transaction(catalog.connection) is False
    catalog.begin_transaction().rollback()


# -- join_or_begin_transaction (#115) -----------------------------------------


def _ids(table: Table) -> list[int]:
    ids: list[Any] = table.scan().to_arrow().column("id").to_pylist()
    return sorted(int(i) for i in ids)


def test_join_or_begin_commits_all_statements_as_one_snapshot(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2], ["alice", "bob"], [10, 20]))
    conn = catalog.connection
    fqn = table.fully_qualified_name
    snapshots_before = len(table.snapshots())

    with join_or_begin_transaction(conn):
        assert _connection_in_transaction(conn) is True
        conn.execute(f"DELETE FROM {fqn}")
        conn.execute(f"INSERT INTO {fqn} VALUES (3, 'carol', 30)")

    assert _connection_in_transaction(conn) is False
    assert _ids(table) == [3]
    assert len(table.snapshots()) == snapshots_before + 1


def test_join_or_begin_rolls_back_and_reraises_on_failed_statement(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2], ["alice", "bob"], [10, 20]))
    conn = catalog.connection
    fqn = table.fully_qualified_name
    snapshots_before = len(table.snapshots())

    with pytest.raises(duckdb.ConstraintException, match="NOT NULL"):
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {fqn}")
            conn.execute(f"INSERT INTO {fqn} VALUES (NULL, 'carol', 30)")

    assert _connection_in_transaction(conn) is False
    assert _ids(table) == [1, 2]
    assert len(table.snapshots()) == snapshots_before
    # The connection is usable afterwards.
    table.append(_make_df([3], ["carol"], [30]))
    assert _ids(table) == [1, 2, 3]


def test_join_or_begin_rolls_back_on_non_duckdb_exception(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    conn = catalog.connection
    error = RuntimeError("boom")

    with pytest.raises(RuntimeError) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")
            raise error

    assert excinfo.value is error
    assert _connection_in_transaction(conn) is False
    assert _ids(table) == [1]


def test_join_or_begin_failed_rollback_keeps_original_error(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    error = RuntimeError("boom")

    with pytest.raises(RuntimeError) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute("COMMIT")  # ends the transaction, so the ROLLBACK fails
            raise error

    assert excinfo.value is error
    assert any("ROLLBACK after this error also failed" in note for note in excinfo.value.__notes__)
    assert _connection_in_transaction(conn) is False


def test_join_or_begin_failed_commit_raises_and_frees_connection(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2], ["alice", "bob"], [10, 20]))
    conn = catalog.connection
    fqn = table.fully_qualified_name

    with pytest.raises(duckdb.TransactionException, match="conflict"):
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {fqn}")
            # A concurrent delete committed on another cursor makes our COMMIT conflict.
            conn.cursor().execute(f"DELETE FROM {fqn} WHERE id = 1")

    # DuckDB ends the transaction on a failed COMMIT; nothing of ours landed.
    assert _connection_in_transaction(conn) is False
    assert _ids(table) == [2]
    with join_or_begin_transaction(conn):
        conn.execute(f"INSERT INTO {fqn} VALUES (3, 'carol', 30)")
    assert _ids(table) == [2, 3]


class _FailingStatements:
    """Connection proxy that fails the given statements without running them.

    ``failures`` maps an upper-cased statement (``"COMMIT"``, ``"ROLLBACK"``)
    to how many times it fails before it is passed through; ``-1`` fails it
    every time.  Simulates a COMMIT or ROLLBACK that errors and leaves the
    transaction open.
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection, failures: dict[str, int]) -> None:
        self._conn = conn
        self._failures = dict(failures)

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        key = sql.strip().upper()
        remaining = self._failures.get(key, 0)
        if remaining != 0:
            self._failures[key] = remaining - 1
            raise duckdb.TransactionException(f"injected {key} failure")
        return self._conn.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def _failing(conn: duckdb.DuckDBPyConnection, failures: dict[str, int]) -> duckdb.DuckDBPyConnection:
    return cast(duckdb.DuckDBPyConnection, _FailingStatements(conn, failures))


def test_join_or_begin_retries_rollback_left_open(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    real = catalog.connection
    conn = _failing(real, {"ROLLBACK": 1})
    error = RuntimeError("boom")

    with pytest.raises(RuntimeError) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")
            raise error

    assert excinfo.value is error
    assert any("ROLLBACK after this error also failed" in note for note in excinfo.value.__notes__)
    # The retry closed the stale transaction, so later writes autocommit again.
    assert _connection_in_transaction(real) is False
    assert _ids(table) == [1]


def test_join_or_begin_notes_transaction_left_open_after_rollback_retry(catalog: Catalog, table: Table) -> None:
    real = catalog.connection
    conn = _failing(real, {"ROLLBACK": -1})
    error = RuntimeError("boom")

    with pytest.raises(RuntimeError) as excinfo:
        with join_or_begin_transaction(conn):
            raise error

    assert excinfo.value is error
    assert any("still has an open transaction" in note for note in excinfo.value.__notes__)
    assert _connection_in_transaction(real) is True
    real.execute("ROLLBACK")


def test_join_or_begin_rolls_back_commit_failure_left_open(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    real = catalog.connection
    conn = _failing(real, {"COMMIT": 1})

    with pytest.raises(duckdb.TransactionException, match="injected COMMIT failure"):
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")

    assert _connection_in_transaction(real) is False
    assert _ids(table) == [1]


def test_join_or_begin_notes_transaction_left_open_after_commit_failure(catalog: Catalog, table: Table) -> None:
    real = catalog.connection
    conn = _failing(real, {"COMMIT": 1, "ROLLBACK": -1})

    with pytest.raises(duckdb.TransactionException, match="injected COMMIT failure") as excinfo:
        with join_or_begin_transaction(conn):
            pass

    assert any("still has an open transaction" in note for note in excinfo.value.__notes__)
    assert _connection_in_transaction(real) is True
    real.execute("ROLLBACK")


_STATE_CHECK = "SELECT CURRENT_TRANSACTION_ID()"


class _Injected:
    """Connection proxy that raises queued exceptions from given statements.

    ``rules`` maps an upper-cased statement to a queue consumed one entry per
    call: ``None`` passes the call through; ``(error, run_first)`` raises
    ``error``, after really running the statement if ``run_first``.  Each
    transaction-state check runs ``_STATE_CHECK`` twice.
    """

    def __init__(
        self,
        conn: duckdb.DuckDBPyConnection,
        rules: dict[str, list[tuple[BaseException, bool] | None]],
    ) -> None:
        self._conn = conn
        self._rules = {key: list(queue) for key, queue in rules.items()}

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        queue = self._rules.get(sql.strip().upper())
        rule = queue.pop(0) if queue else None
        if rule is None:
            return self._conn.execute(sql, *args, **kwargs)
        error, run_first = rule
        if run_first:
            self._conn.execute(sql, *args, **kwargs)
        raise error

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def _injected(
    conn: duckdb.DuckDBPyConnection, rules: dict[str, list[tuple[BaseException, bool] | None]]
) -> duckdb.DuckDBPyConnection:
    return cast(duckdb.DuckDBPyConnection, _Injected(conn, rules))


def test_join_or_begin_interrupt_after_begin_closes_transaction(catalog: Catalog, table: Table) -> None:
    real = catalog.connection
    interrupt = KeyboardInterrupt()
    conn = _injected(real, {"BEGIN TRANSACTION": [(interrupt, True)]})

    with pytest.raises(KeyboardInterrupt) as excinfo:
        with join_or_begin_transaction(conn):
            pytest.fail("body must not run")

    assert excinfo.value is interrupt
    assert _connection_in_transaction(real) is False
    # The next write commits its own snapshot instead of joining a stale transaction.
    snapshots_before = len(table.snapshots())
    with join_or_begin_transaction(real):
        real.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (1, 'alice', 10)")
    assert len(table.snapshots()) == snapshots_before + 1


def test_join_or_begin_begin_failure_without_transaction_adds_no_notes(catalog: Catalog) -> None:
    real = catalog.connection
    error = duckdb.ConnectionException("injected BEGIN failure")
    conn = _injected(real, {"BEGIN TRANSACTION": [(error, False)]})

    with pytest.raises(duckdb.ConnectionException) as excinfo:
        with join_or_begin_transaction(conn):
            pytest.fail("body must not run")

    assert excinfo.value is error
    assert getattr(excinfo.value, "__notes__", []) == []
    assert _connection_in_transaction(real) is False


def test_join_or_begin_interrupted_rollback_still_rolls_back_then_reraises_interrupt(
    catalog: Catalog, table: Table
) -> None:
    """Original is an ordinary error: cleanup finishes, then the interrupt propagates."""
    table.append(_make_df([1], ["alice"], [10]))
    real = catalog.connection
    interrupt = KeyboardInterrupt()
    conn = _injected(real, {"ROLLBACK": [(interrupt, False)]})
    error = RuntimeError("boom")

    with pytest.raises(KeyboardInterrupt) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")
            raise error

    assert excinfo.value is interrupt
    assert excinfo.value.__context__ is error
    assert any("ROLLBACK after this error also failed" in note for note in error.__notes__)
    assert _connection_in_transaction(real) is False
    assert _ids(table) == [1]


def test_join_or_begin_interrupt_during_cleanup_of_interrupt_keeps_original(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    real = catalog.connection
    second = KeyboardInterrupt("second")
    conn = _injected(real, {"ROLLBACK": [(second, False)]})
    first = KeyboardInterrupt("first")

    with pytest.raises(KeyboardInterrupt) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")
            raise first

    assert excinfo.value is first
    assert any("ROLLBACK after this error also failed: KeyboardInterrupt('second')" in n for n in first.__notes__)
    assert _connection_in_transaction(real) is False
    assert _ids(table) == [1]


def test_join_or_begin_unknown_state_after_failed_commit_still_rolls_back(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    real = catalog.connection
    commit_error = duckdb.TransactionException("injected COMMIT failure")
    check_error = duckdb.ConnectionException("injected state-check failure")
    # Entry check (2 SELECTs) passes; the first recovery check fails after running.
    conn = _injected(
        real,
        {"COMMIT": [(commit_error, False)], _STATE_CHECK: [None, None, (check_error, True)]},
    )

    with pytest.raises(duckdb.TransactionException) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")

    assert excinfo.value is commit_error
    assert any("Checking the transaction state failed" in note for note in commit_error.__notes__)
    assert not any("still has an open transaction" in note for note in commit_error.__notes__)
    assert _connection_in_transaction(real) is False
    assert _ids(table) == [1]


def test_join_or_begin_successful_rollback_retry_skips_final_state_check(catalog: Catalog) -> None:
    real = catalog.connection
    commit_error = duckdb.TransactionException("injected COMMIT failure")
    check_error = duckdb.ConnectionException("injected state-check failure")
    # Entry check and first recovery check pass; a further check would fail.
    conn = _injected(
        real,
        {"COMMIT": [(commit_error, False)], _STATE_CHECK: [None, None, None, None, (check_error, False)]},
    )

    with pytest.raises(duckdb.TransactionException) as excinfo:
        with join_or_begin_transaction(conn):
            pass

    assert excinfo.value is commit_error
    assert getattr(commit_error, "__notes__", []) == []
    assert _connection_in_transaction(real) is False


def test_join_or_begin_unknown_state_after_failed_rollback_retry_is_noted(catalog: Catalog) -> None:
    real = catalog.connection
    commit_error = duckdb.TransactionException("injected COMMIT failure")
    rollback_error = duckdb.TransactionException("injected ROLLBACK failure")
    check_error = duckdb.ConnectionException("injected state-check failure")
    conn = _injected(
        real,
        {
            "COMMIT": [(commit_error, False)],
            "ROLLBACK": [(rollback_error, False)],
            _STATE_CHECK: [None, None, None, None, (check_error, False)],
        },
    )

    with pytest.raises(duckdb.TransactionException) as excinfo:
        with join_or_begin_transaction(conn):
            pass

    assert excinfo.value is commit_error
    assert any("Retrying ROLLBACK failed" in note for note in commit_error.__notes__)
    assert any("transaction state is unknown" in note for note in commit_error.__notes__)
    assert not any("still has an open transaction" in note for note in commit_error.__notes__)
    assert _connection_in_transaction(real) is True
    real.execute("ROLLBACK")


def test_join_or_begin_rollback_retry_that_raises_but_closes_adds_no_open_note(catalog: Catalog) -> None:
    real = catalog.connection
    commit_error = duckdb.TransactionException("injected COMMIT failure")
    rollback_error = duckdb.TransactionException("injected ROLLBACK failure")
    conn = _injected(real, {"COMMIT": [(commit_error, False)], "ROLLBACK": [(rollback_error, True)]})

    with pytest.raises(duckdb.TransactionException) as excinfo:
        with join_or_begin_transaction(conn):
            pass

    assert excinfo.value is commit_error
    assert any("Retrying ROLLBACK failed" in note for note in commit_error.__notes__)
    assert not any("open transaction" in note or "unknown" in note for note in commit_error.__notes__)
    assert _connection_in_transaction(real) is False


def test_join_or_begin_interrupt_after_body_before_commit_rolls_back(catalog: Catalog, table: Table) -> None:
    """An interrupt delivered once the body has finished, before COMMIT runs, rolls back."""
    table.append(_make_df([1], ["alice"], [10]))
    conn = catalog.connection
    generator_code = cast(Any, join_or_begin_transaction).__wrapped__.__code__
    interrupt = KeyboardInterrupt()
    pending = [interrupt]

    def local_trace(frame: FrameType, event: str, arg: object) -> Any:
        # Raising from a trace function raises in the traced frame: here, at
        # the first line the generator runs after resuming from the body.
        if event == "line" and pending:
            raise pending.pop()
        return local_trace

    def global_trace(frame: FrameType, event: str, arg: object) -> Any:
        return local_trace if frame.f_code is generator_code else None

    previous = sys.gettrace()
    try:
        with pytest.raises(KeyboardInterrupt) as excinfo:
            with join_or_begin_transaction(conn):
                conn.execute(f"DELETE FROM {table.fully_qualified_name}")
                sys.settrace(global_trace)
    finally:
        sys.settrace(previous)

    assert excinfo.value is interrupt
    assert _connection_in_transaction(conn) is False
    assert _ids(table) == [1]


def test_join_or_begin_interrupted_state_check_still_rolls_back_then_reraises_interrupt(
    catalog: Catalog, table: Table
) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    real = catalog.connection
    commit_error = duckdb.TransactionException("injected COMMIT failure")
    interrupt = KeyboardInterrupt()
    conn = _injected(
        real,
        {"COMMIT": [(commit_error, False)], _STATE_CHECK: [None, None, (interrupt, True)]},
    )

    with pytest.raises(KeyboardInterrupt) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"DELETE FROM {table.fully_qualified_name}")

    assert excinfo.value is interrupt
    assert excinfo.value.__context__ is commit_error
    assert any("Checking the transaction state failed" in note for note in commit_error.__notes__)
    assert _connection_in_transaction(real) is False
    assert _ids(table) == [1]


def test_join_or_begin_joins_open_transaction_without_finalizing_it(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))
    conn = catalog.connection
    txn = catalog.begin_transaction()

    with join_or_begin_transaction(conn):
        conn.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (2, 'bob', 20)")

    # Still the caller's transaction: not committed, and the caller decides.
    assert _connection_in_transaction(conn) is True
    assert txn.is_active is True
    txn.rollback()
    assert _ids(table) == [1]


def test_join_or_begin_joins_user_begin(catalog: Catalog, table: Table) -> None:
    conn = catalog.connection
    conn.execute("BEGIN TRANSACTION")

    with join_or_begin_transaction(conn):
        conn.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (1, 'alice', 10)")

    assert _connection_in_transaction(conn) is True
    conn.execute("COMMIT")
    assert _ids(table) == [1]


def test_join_or_begin_failure_in_joined_transaction_leaves_it_open(catalog: Catalog, table: Table) -> None:
    """A failure is re-raised; the caller's transaction is neither rolled back nor committed."""
    table.append(_make_df([1], ["alice"], [10]))
    conn = catalog.connection
    txn = catalog.begin_transaction()

    with pytest.raises(duckdb.ConstraintException) as excinfo:
        with join_or_begin_transaction(conn):
            conn.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (NULL, 'bob', 20)")

    assert any("must be rolled back" in note for note in excinfo.value.__notes__)
    # DuckDB has aborted the caller's transaction; it stays open until the caller ends it.
    assert _connection_in_transaction(conn) is True
    assert txn.is_active is True
    with pytest.raises(duckdb.TransactionException, match="aborted"):
        conn.execute("SELECT 1")
    txn.rollback()
    assert _ids(table) == [1]


def test_transaction_append_and_delete_same_table(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.append(_make_df([4], ["dave"], [40]))
        tbl.delete(EqualTo("name", "bob"))

    result = table.scan().to_arrow()
    names = sorted(result.column("name").to_pylist())
    assert names == ["alice", "carol", "dave"]


def test_transaction_upsert_in_txn(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2], ["alice", "bob"], [10, 20]))

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        # Update id=1 value, insert id=3
        upsert_df = _make_df([1, 3], ["alice", "carol"], [99, 30])
        result = tbl.upsert(upsert_df, join_cols=["id"])

    assert result.rows_updated == 1
    assert result.rows_inserted == 1

    arrow = table.scan().to_arrow()
    rows = {r["id"]: r for r in arrow.to_pylist()}
    assert rows[1]["value"] == 99
    assert rows[3]["name"] == "carol"


def test_transaction_overwrite_partial_filter_in_txn(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30]))

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        # Overwrite only rows where name = 'bob'
        tbl.overwrite(
            _make_df([2], ["robert"], [25]),
            overwrite_filter=EqualTo("name", "bob"),
        )

    result = table.scan().to_arrow()
    names = sorted(result.column("name").to_pylist())
    assert names == ["alice", "carol", "robert"]


def test_transaction_context_manager_already_committed(catalog: Catalog, table: Table) -> None:
    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.append(_make_df([1], ["alice"], [10]))
        txn.commit()  # manually commit inside the block

    # __exit__ should be a no-op; data should still be committed
    assert table.scan().count() == 1


def test_transaction_context_manager_already_rolled_back(catalog: Catalog, table: Table) -> None:
    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.append(_make_df([1], ["alice"], [10]))
        txn.rollback()  # manually rollback inside the block

    # __exit__ should be a no-op; data should not be visible
    assert table.scan().count() == 0


def test_transaction_empty_commit(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    txn.commit()
    # No error, no data change
    assert table.scan().count() == 0


def test_transaction_scan_within_txn(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.append(_make_df([2], ["bob"], [20]))
        # Read inside the transaction should see uncommitted data
        count = tbl.scan().count()
        assert count == 2

    # After commit, count is still 2
    assert table.scan().count() == 2


def test_transaction_schema_evolution_in_txn(catalog: Catalog, table: Table) -> None:
    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.update_schema().add_column("extra", IntegerType()).commit()
        # Append with new schema
        df = pa.table(
            {
                "id": pa.array([1], type=pa.int32()),
                "name": pa.array(["alice"], type=pa.string()),
                "value": pa.array([10], type=pa.int32()),
                "extra": pa.array([42], type=pa.int32()),
            }
        )
        tbl.append(df)

    result = table.refresh().scan().to_arrow()
    assert result.num_rows == 1
    assert "extra" in result.column_names
    assert result.column("extra").to_pylist() == [42]


def test_transaction_exception_during_operation_rolls_back(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"], [10]))

    with pytest.raises(Exception):
        with catalog.begin_transaction() as txn:
            tbl = txn.load_table("txn_tbl")
            # This should fail: wrong number of columns / type mismatch
            bad_df = pa.table({"wrong_col": pa.array(["not_an_int"])})
            tbl.append(bad_df)

    # Original data should still be intact
    assert table.scan().count() == 1


def test_transaction_load_nonexistent_table_raises(catalog: Catalog, table: Table) -> None:
    txn = catalog.begin_transaction()
    try:
        with pytest.raises(Exception):
            txn.load_table("nope")
    finally:
        txn.rollback()


def test_transaction_multiple_appends_same_table(catalog: Catalog, table: Table) -> None:
    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.append(_make_df([1], ["alice"], [10]))
        tbl.append(_make_df([2], ["bob"], [20]))

    result = table.scan().to_arrow()
    assert result.num_rows == 2
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 2]


def test_transaction_delete_all_then_append_in_txn(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1, 2], ["alice", "bob"], [10, 20]))
    assert table.scan().count() == 2

    with catalog.begin_transaction() as txn:
        tbl = txn.load_table("txn_tbl")
        tbl.delete("1=1")  # delete everything
        tbl.append(_make_df([3], ["carol"], [30]))

    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["carol"]
