"""Tests for snapshot rollback."""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from pyducklake import Catalog, Schema, Table
from pyducklake.exceptions import DucklakeError
from pyducklake.table import _fold_identifier_case
from pyducklake.transaction import _connection_in_transaction
from pyducklake.types import BigIntType, IntegerType, NestedField, StringType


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
    )
    return catalog.create_table("rollback_tbl", schema)


def _make_df(ids: list[int], names: list[str]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "name": pa.array(names, type=pa.string()),
        }
    )


def test_rollback_to_snapshot(table: Table) -> None:
    """Write v1, write v2, rollback to v1's snapshot, verify v1 data."""
    v1 = _make_df([1, 2], ["alice", "bob"])
    table.append(v1)
    snap_v1 = table.current_snapshot()
    assert snap_v1 is not None

    v2 = _make_df([3], ["carol"])
    table.append(v2)
    assert table.scan().count() == 3

    table.rollback_to_snapshot(snap_v1.snapshot_id)
    result = table.scan().to_arrow()
    assert result.num_rows == 2
    assert set(result.column("name").to_pylist()) == {"alice", "bob"}


def test_rollback_to_snapshot_preserves_schema(table: Table) -> None:
    """Schema unchanged after rollback."""
    v1 = _make_df([1], ["alice"])
    table.append(v1)
    snap = table.current_snapshot()
    assert snap is not None

    schema_before = table.schema
    table.append(_make_df([2], ["bob"]))
    table.rollback_to_snapshot(snap.snapshot_id)
    table.refresh()
    assert table.schema == schema_before


def test_rollback_creates_exactly_one_snapshot(table: Table) -> None:
    """A rollback that changes the table commits exactly one snapshot (#122)."""
    table.append(_make_df([1], ["alice"]))
    snap = table.current_snapshot()
    assert snap is not None
    table.append(_make_df([2], ["bob"]))

    snapshots_before = len(table.snapshots())
    table.rollback_to_snapshot(snap.snapshot_id)
    assert len(table.snapshots()) == snapshots_before + 1


def test_rollback_to_first_snapshot(table: Table) -> None:
    """Rollback to the very first data snapshot."""
    table.append(_make_df([1], ["alice"]))
    first_snap = table.current_snapshot()
    assert first_snap is not None

    table.append(_make_df([2], ["bob"]))
    table.append(_make_df([3], ["carol"]))
    assert table.scan().count() == 3

    table.rollback_to_snapshot(first_snap.snapshot_id)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["alice"]


def test_rollback_to_invalid_snapshot_raises(table: Table) -> None:
    """Nonexistent snapshot_id raises ValueError."""
    with pytest.raises(ValueError, match="does not exist"):
        table.rollback_to_snapshot(99999)


def test_rollback_to_timestamp(table: Table) -> None:
    """Write data at t1, more at t2, rollback to t1."""
    table.append(_make_df([1], ["alice"]))
    snap1 = table.current_snapshot()
    assert snap1 is not None

    # Small delay so timestamps differ
    time.sleep(0.1)

    table.append(_make_df([2], ["bob"]))
    assert table.scan().count() == 2

    table.rollback_to_timestamp(snap1.timestamp)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["alice"]


def test_rollback_to_timestamp_before_any_data_raises(table: Table) -> None:
    """Timestamp before table creation raises ValueError."""
    table.append(_make_df([1], ["alice"]))
    very_old = datetime(2000, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="No snapshot exists"):
        table.rollback_to_timestamp(very_old)


def test_rollback_then_append(table: Table) -> None:
    """Rollback, then append new data on top."""
    table.append(_make_df([1], ["alice"]))
    snap = table.current_snapshot()
    assert snap is not None

    table.append(_make_df([2], ["bob"]))
    table.rollback_to_snapshot(snap.snapshot_id)

    table.append(_make_df([3], ["carol"]))
    result = table.scan().to_arrow()
    assert result.num_rows == 2
    assert set(result.column("name").to_pylist()) == {"alice", "carol"}


def test_rollback_then_time_travel_to_pre_rollback(table: Table) -> None:
    """Can still time-travel to see pre-rollback state."""
    table.append(_make_df([1], ["alice"]))
    snap_with_alice = table.current_snapshot()
    assert snap_with_alice is not None

    table.append(_make_df([2], ["bob"]))
    snap_with_both = table.current_snapshot()
    assert snap_with_both is not None

    # Rollback to snapshot with only alice
    table.rollback_to_snapshot(snap_with_alice.snapshot_id)

    # Current state: just alice
    assert table.scan().count() == 1

    # Time travel to pre-rollback snapshot should still show both rows
    pre_rollback = table.scan(snapshot_id=snap_with_both.snapshot_id).to_arrow()
    assert pre_rollback.num_rows == 2


def test_rollback_empty_table(table: Table) -> None:
    """Rollback to snapshot when table was empty."""
    # Write data, get a snapshot, then write more
    table.append(_make_df([1], ["alice"]))
    snap_with_data = table.current_snapshot()
    assert snap_with_data is not None

    # Delete all data
    table.delete("1=1")
    empty_snap = table.current_snapshot()
    assert empty_snap is not None

    # Write again
    table.append(_make_df([2], ["bob"]))
    assert table.scan().count() == 1

    # Rollback to when it was empty
    snapshots_before = len(table.snapshots())
    table.rollback_to_snapshot(empty_snap.snapshot_id)
    assert table.scan().to_arrow().num_rows == 0
    assert len(table.snapshots()) == snapshots_before + 1


# -- Atomicity, snapshot count and contents (#122) ------------------------------


def _rows(table: Table) -> list[tuple[Any, ...]]:
    """Every row of the table, read from the data (not metadata), in a stable order."""
    return sorted((tuple(row.values()) for row in table.scan().to_arrow().to_pylist()), key=repr)


def _rows_at(table: Table, snapshot_id: int) -> list[tuple[Any, ...]]:
    return sorted((tuple(row.values()) for row in table.scan(snapshot_id=snapshot_id).to_arrow().to_pylist()), key=repr)


def _temp_tables(catalog: Catalog) -> list[str]:
    rows = catalog.fetchall("SELECT table_name FROM duckdb_tables() WHERE temporary")
    return sorted(str(r[0]) for r in rows)


def _head(table: Table) -> int:
    snap = table.current_snapshot()
    assert snap is not None
    return snap.snapshot_id


def _expire_one(table: Table, snapshot_id: int) -> None:
    """Expire a specific ID while preserving older rollback targets."""
    table.catalog.connection.execute(
        "CALL ducklake_expire_snapshots(?, versions := [?::UBIGINT])", [table.catalog.name, snapshot_id]
    )
    assert snapshot_id not in {s.snapshot_id for s in table.snapshots()}


def test_rollback_preserves_duplicates_and_nulls(table: Table) -> None:
    """Rolled-back contents equal the target's, row for row."""
    table.append(_make_df([1, 2, 2, 3], ["a", "b", "b", None]))  # type: ignore[list-item]
    target = _head(table)
    expected = _rows(table)
    table.append(_make_df([4], ["d"]))
    table.delete("id = 2")

    table.rollback_to_snapshot(target)

    assert _rows(table) == expected
    assert expected.count((2, "b")) == 2


def test_rollback_with_deletes_and_file_data(catalog: Catalog) -> None:
    """Target with Parquet files, deletes and inlined rows round-trips exactly."""
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
    )
    table = catalog.create_table("big", schema)
    table.append(_make_df(list(range(5000)), [f"n{i % 7}" for i in range(5000)]))
    table.append(_make_df([1, 1], ["dup", "dup"]))
    table.delete("id < 3")
    target = _head(table)
    expected = _rows(table)
    table.append(_make_df([9000], ["late"]))
    table.delete("id BETWEEN 100 AND 200")
    before = len(table.snapshots())

    table.rollback_to_snapshot(target)

    assert _rows(table) == expected
    assert len(table.snapshots()) == before + 1


def test_rollback_failure_leaves_table_unchanged(table: Table) -> None:
    """An INSERT that fails after the DELETE rolls both back (#122).

    NULLs at the target cannot go back into a column made NOT NULL since.
    """
    table.append(_make_df([1, 2], ["alice", None]))  # type: ignore[list-item]
    target = _head(table)
    table.delete("name IS NULL")
    with table.update_schema() as update:
        update.set_nullability("name", required=True)
    table.append(_make_df([3], ["carol"]))
    before_rows = _rows(table)
    before_snapshots = len(table.snapshots())

    with pytest.raises(duckdb.ConstraintException):
        table.rollback_to_snapshot(target)

    assert _rows(table) == before_rows
    assert len(table.snapshots()) == before_snapshots
    assert not _connection_in_transaction(table.catalog.connection)
    assert _temp_tables(table.catalog) == []


def test_rollback_leaves_no_temp_table_and_keeps_callers(table: Table) -> None:
    """The working copy is dropped, and a caller's temp table of the old name is untouched."""
    conn = table.catalog.connection
    conn.execute("CREATE TEMP TABLE _pyducklake_rollback AS SELECT 42 AS x")
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))

    table.rollback_to_snapshot(target)

    assert _temp_tables(table.catalog) == ["_pyducklake_rollback"]
    assert conn.execute("SELECT x FROM temp.main._pyducklake_rollback").fetchall() == [(42,)]


def test_rollback_to_older_unchanged_target_still_rewrites(catalog: Catalog, table: Table) -> None:
    """Only the catalog's current snapshot is a no-op; an older target is always rewritten."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    other = catalog.create_table("other", Schema(NestedField(field_id=1, name="x", field_type=IntegerType())))
    other.append(pa.table({"x": pa.array([1], type=pa.int32())}))
    before = len(table.snapshots())

    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice")]
    assert len(table.snapshots()) == before + 1


def test_rollback_twice_to_same_target_adds_a_snapshot_each_time(table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    before = len(table.snapshots())

    table.rollback_to_snapshot(target)
    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice")]
    assert len(table.snapshots()) == before + 2


def test_rollback_after_intermediate_snapshot_expired(catalog: Catalog, table: Table) -> None:
    """Expiring the snapshot that changed the table must not make the rollback a no-op."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    middle = _head(table)
    other = catalog.create_table("other", Schema(NestedField(field_id=1, name="x", field_type=IntegerType())))
    other.append(pa.table({"x": pa.array([1], type=pa.int32())}))
    _expire_one(table, middle)
    before = len(table.snapshots())

    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice")]
    assert len(table.snapshots()) == before + 1


@pytest.mark.parametrize("maintenance", ["compact", "checkpoint", "rewrite_data_files", "expire_intermediate"])
def test_rollback_after_maintenance(table: Table, maintenance: str) -> None:
    """Maintenance between the target and the head does not change what the target restores."""
    table.append(_make_df(list(range(3000)), [f"n{i % 5}" for i in range(3000)]))
    table.append(_make_df([1, 1, 5000], ["dup", "dup", None]))  # type: ignore[list-item]
    table.delete("id < 10")
    target = _head(table)
    expected = _rows(table)
    table.append(_make_df(list(range(6000, 9000)), ["late"] * 3000))
    middle = _head(table)
    table.delete("id BETWEEN 100 AND 2000")
    table.append(_make_df([9999], ["last"]))

    if maintenance == "compact":
        table.maintenance().compact()
    elif maintenance == "checkpoint":
        table.maintenance().checkpoint()
    elif maintenance == "rewrite_data_files":
        table.maintenance().rewrite_data_files()
    else:
        _expire_one(table, middle)

    table.rollback_to_snapshot(target)

    assert _rows(table) == expected


def test_rollback_table_with_user_column_named_snapshot_id(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="snapshot_id", field_type=IntegerType()),
    )
    table = catalog.create_table("shadow", schema)
    table.append(pa.table({"id": pa.array([1, 2], pa.int32()), "snapshot_id": pa.array([None, 7], pa.int32())}))
    target = _head(table)
    expected = _rows(table)
    table.append(pa.table({"id": pa.array([3], pa.int32()), "snapshot_id": pa.array([None], pa.int32())}))

    table.rollback_to_snapshot(target)

    assert _rows(table) == expected


def test_rollback_after_table_rename_raises(catalog: Catalog, table: Table) -> None:
    """Known limitation: the table is looked up by its current name at the target."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    catalog.rename_table("rollback_tbl", "renamed_tbl")
    renamed = catalog.load_table("renamed_tbl")
    renamed.append(_make_df([2], ["bob"]))
    before = len(renamed.snapshots())

    with pytest.raises(ValueError, match="did not exist at snapshot"):
        renamed.rollback_to_snapshot(target)

    assert _rows(renamed) == [(1, "alice"), (2, "bob")]
    assert len(renamed.snapshots()) == before


def test_rollback_rebuilds_map_after_concurrent_schema_change(table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    """A drop and re-add of a same-name, same-type column committed after the map is built
    must not put the old values into the new column."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    other = table.catalog.connection.cursor()
    fqn = table.fully_qualified_name
    original = Table._rollback_column_map
    calls = 0

    def racing_map(self: Table, snapshot_id: int) -> tuple[int, list[str], list[str]]:
        nonlocal calls
        calls += 1
        result = original(self, snapshot_id)
        if calls == 1:
            other.execute(f'ALTER TABLE {fqn} DROP COLUMN "name"')
            other.execute(f'ALTER TABLE {fqn} ADD COLUMN "name" VARCHAR')
        return result

    monkeypatch.setattr(Table, "_rollback_column_map", racing_map)
    table.rollback_to_snapshot(target)

    assert calls == 2
    assert _rows(table) == [(1, None)]


def test_rollback_gives_up_when_catalog_keeps_changing(table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    other_conn = table.catalog.connection.cursor()
    other_conn.execute(f"CREATE TABLE {table.catalog.fully_qualified_name('main', 'noise')} (x INTEGER)")
    noise = table.catalog.fully_qualified_name("main", "noise")
    original = Table._rollback_column_map

    def racing_map(self: Table, snapshot_id: int) -> tuple[int, list[str], list[str]]:
        result = original(self, snapshot_id)
        other_conn.execute(f"INSERT INTO {noise} VALUES (1)")
        return result

    monkeypatch.setattr(Table, "_rollback_column_map", racing_map)
    before = len(table.snapshots())
    with pytest.raises(DucklakeError, match="changed concurrently"):
        table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice"), (2, "bob")]
    assert not _connection_in_transaction(table.catalog.connection)
    assert len(table.snapshots()) == before + 3  # only the noise inserts


def test_rollback_column_recreated_after_pinned_read_conflicts(table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    """A drop and re-add of a same-name column committed after the transaction's pinned read
    (so after the head check, before EXPLAIN) fails the rollback at COMMIT; old values never
    reach the new column.  A second Catalog cannot attach the same DuckDB file in one process
    ("Unique file handle conflict"), so the other writer is a second connection (cursor)."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    other = table.catalog.connection.cursor()
    fqn = table.fully_qualified_name
    original = Table._pinned_head_snapshot_id
    calls = 0

    def racing_pin(self: Table) -> int:
        nonlocal calls
        calls += 1
        pinned = original(self)
        other.execute(f'ALTER TABLE {fqn} DROP COLUMN "name"')
        other.execute(f'ALTER TABLE {fqn} ADD COLUMN "name" VARCHAR')
        return pinned

    monkeypatch.setattr(Table, "_pinned_head_snapshot_id", racing_pin)
    before = len(table.snapshots())
    with pytest.raises(duckdb.TransactionException, match="altered"):
        table.rollback_to_snapshot(target)

    assert calls == 1
    assert _rows(table) == [(1, None), (2, None)]
    assert len(table.snapshots()) == before + 2  # the drop and the re-add, nothing from the rollback
    assert _temp_tables(table.catalog) == []
    assert not _connection_in_transaction(table.catalog.connection)


# -- Schema changes since the target --------------------------------------------


def test_rollback_column_added_since_gets_null(table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    with table.update_schema() as update:
        update.add_column("age", IntegerType())
    table.append(pa.table({"id": pa.array([2], pa.int32()), "name": ["bob"], "age": pa.array([30], pa.int32())}))

    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice", None)]


def test_rollback_column_dropped_since_is_not_restored(table: Table) -> None:
    """Values of a dropped column are lost; no other column receives them.

    Same column count and types as at the target, so a positional copy would bind.
    """
    with table.update_schema() as update:
        update.add_column("extra", StringType())
    table.append(pa.table({"id": pa.array([1], pa.int32()), "name": ["alice"], "extra": ["x"]}))
    target = _head(table)
    with table.update_schema() as update:
        update.drop_column("name")
        update.add_column("score", StringType())

    table.rollback_to_snapshot(target)

    table.refresh()
    assert [f.name for f in table.schema.fields] == ["id", "extra", "score"]
    assert _rows(table) == [(1, "x", None)]


def test_rollback_when_no_target_column_survives_raises(table: Table) -> None:
    """Every column the table had at the target was dropped since: refused, nothing changed."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    with table.update_schema() as update:
        update.add_column("score", StringType())
    with table.update_schema() as update:
        update.drop_column("id")
        update.drop_column("name")
    before = len(table.snapshots())

    with pytest.raises(ValueError, match="none of its columns at that snapshot exists now"):
        table.rollback_to_snapshot(target)

    assert len(table.snapshots()) == before
    assert _rows(table) == [(None,)]


def test_rollback_column_renamed_since_maps_by_id(table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    with table.update_schema() as update:
        update.rename_column("name", "full_name")
    table.append(pa.table({"id": pa.array([2], pa.int32()), "full_name": ["bob"]}))

    table.rollback_to_snapshot(target)

    result = table.scan().to_arrow()
    assert result.column_names == ["id", "full_name"]
    assert _rows(table) == [(1, "alice")]


def test_rollback_column_dropped_and_readded_under_same_name(table: Table) -> None:
    """A new column that reuses a dropped column's name is a different column."""
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    with table.update_schema() as update:
        update.drop_column("name")
    with table.update_schema() as update:
        update.add_column("name", StringType())

    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, None)]


def test_rollback_column_type_widened_since(table: Table) -> None:
    table.append(_make_df([1, 2_000_000_000], ["alice", "bob"]))
    target = _head(table)
    with table.update_schema() as update:
        update.update_column("id", BigIntType())
    table.append(pa.table({"id": pa.array([2**40], pa.int64()), "name": ["big"]}))

    table.rollback_to_snapshot(target)

    assert table.scan().to_arrow().schema.field("id").type == pa.int64()
    assert _rows(table) == [(1, "alice"), (2_000_000_000, "bob")]


def test_rollback_refuses_changed_nested_column(catalog: Catalog) -> None:
    """A struct whose fields changed since the target is refused before anything is deleted."""
    conn = catalog.connection
    catalog.create_namespace("ns")
    conn.execute('CREATE TABLE "test_cat"."ns"."s" (id INTEGER, s STRUCT(x INTEGER, y INTEGER))')
    table = catalog.load_table(("ns", "s"))
    conn.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (1, {{'x': 1, 'y': 2}})")
    target = _head(table)
    conn.execute(f"ALTER TABLE {table.fully_qualified_name} RENAME COLUMN s.x TO xx")
    conn.execute(f"INSERT INTO {table.fully_qualified_name} VALUES (2, {{'xx': 3, 'y': 4}})")
    before_rows = _rows(table)
    before_snapshots = len(table.snapshots())

    with pytest.raises(ValueError, match="nested column 's'"):
        table.rollback_to_snapshot(target)

    assert _rows(table) == before_rows
    assert len(table.snapshots()) == before_snapshots


def _deep_struct_table(catalog: Catalog) -> tuple[Table, int]:
    catalog.create_namespace("ns")
    catalog.connection.execute(
        'CREATE TABLE "test_cat"."ns"."d" (id INTEGER, s STRUCT(a STRUCT(x INTEGER, y INTEGER), l INTEGER[]))'
    )
    table = catalog.load_table(("ns", "d"))
    catalog.connection.execute(
        f"INSERT INTO {table.fully_qualified_name} VALUES (1, {{'a': {{'x': 1, 'y': 2}}, 'l': [3]}})"
    )
    target = _head(table)
    catalog.connection.execute(
        f"INSERT INTO {table.fully_qualified_name} VALUES (2, {{'a': {{'x': 4, 'y': 5}}, 'l': []}})"
    )
    return table, target


def test_rollback_unchanged_deeply_nested_column(catalog: Catalog) -> None:
    table, target = _deep_struct_table(catalog)

    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, {"a": {"x": 1, "y": 2}, "l": [3]})]


def test_rollback_refuses_changed_grandchild_field(catalog: Catalog) -> None:
    """A rename two levels below a top-level column is a change to that column."""
    table, target = _deep_struct_table(catalog)
    catalog.connection.execute(f"ALTER TABLE {table.fully_qualified_name} RENAME COLUMN s.a.x TO xx")
    before_rows = _rows(table)
    before_snapshots = len(table.snapshots())

    with pytest.raises(ValueError, match="nested column 's'"):
        table.rollback_to_snapshot(target)

    assert _rows(table) == before_rows
    assert len(table.snapshots()) == before_snapshots


def test_rollback_partitioned_table_after_spec_change(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
    )
    table = catalog.create_table("p", schema)
    with table.update_spec() as spec:
        spec.add_field("name")
    table.append(_make_df([1, 2, 3], ["a", "b", "a"]))
    target = _head(table)
    expected = _rows(table)
    with table.update_spec() as spec:
        spec.clear()
    table.append(_make_df([4], ["c"]))

    table.rollback_to_snapshot(target)

    assert _rows(table) == expected


def test_rollback_sorted_table_after_sort_change(table: Table) -> None:
    table.update_sort_order().add_field("name").commit()
    table.append(_make_df([3, 1, 2], ["c", "a", "b"]))
    target = _head(table)
    expected = _rows(table)
    table.update_sort_order().clear().commit()
    table.append(_make_df([4], ["d"]))

    table.rollback_to_snapshot(target)

    assert _rows(table) == expected


# -- Edge cases -----------------------------------------------------------------


def test_rollback_to_snapshot_before_table_existed_raises(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    first = table.snapshots()[0].snapshot_id
    before = len(table.snapshots())

    with pytest.raises(ValueError, match="did not exist at snapshot"):
        table.rollback_to_snapshot(first)

    assert _rows(table) == [(1, "alice")]
    assert len(table.snapshots()) == before


def test_rollback_to_snapshot_of_dropped_predecessor_raises(catalog: Catalog, table: Table) -> None:
    """A snapshot where the name belonged to a since-dropped table is refused."""
    table.append(_make_df([1], ["old"]))
    target = _head(table)
    catalog.drop_table("rollback_tbl")
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
    )
    new_table = catalog.create_table("rollback_tbl", schema)
    new_table.append(_make_df([2], ["new"]))

    with pytest.raises(ValueError, match="did not exist at snapshot"):
        new_table.rollback_to_snapshot(target)

    assert _rows(new_table) == [(2, "new")]


def _two_versions(table: Table) -> int:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    return target


def test_rollback_differently_cased_namespace(catalog: Catalog) -> None:
    """DuckDB resolves ("MAIN", "t") to main.t; the Table keeps the caller's casing."""
    table = catalog.create_table(
        ("MAIN", "rollback_tbl"),
        Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType()),
        ),
    )
    assert table.namespace == "MAIN"
    target = _two_versions(table)

    table.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice")]


def test_rollback_differently_cased_table_name(catalog: Catalog, table: Table) -> None:
    target = _two_versions(table)
    recased = Table(("Main", "ROLLBACK_Tbl"), table.schema, catalog)

    recased.rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice")]


def test_rollback_does_not_fold_non_ascii_case(catalog: Catalog) -> None:
    """DuckDB folds only ASCII letters: "É" and "é" name different schemas."""
    catalog.create_namespace("é")
    table = catalog.create_table(
        ("é", "t"),
        Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType()),
        ),
    )
    target = _two_versions(table)

    with pytest.raises(ValueError, match="did not exist at snapshot"):
        Table(("É", "T"), table.schema, catalog).rollback_to_snapshot(target)

    assert _rows(table) == [(1, "alice"), (2, "bob")]


def test_fold_identifier_case_is_ascii_only() -> None:
    assert _fold_identifier_case("MAIN_Tbl_É") == "main_tbl_É"


def test_rollback_to_expired_snapshot_raises(table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    table.append(_make_df([3], ["carol"]))
    _expire_one(table, target)

    with pytest.raises(ValueError, match="does not exist"):
        table.rollback_to_snapshot(target)

    assert len(_rows(table)) == 3


class _Index:
    def __init__(self, value: int) -> None:
        self._value = value

    def __index__(self) -> int:
        return self._value


@pytest.mark.parametrize("bad", [True, False, "1", 1.0, None])
def test_rollback_rejects_non_integer_snapshot_id(table: Table, bad: object) -> None:
    table.append(_make_df([1], ["alice"]))
    with pytest.raises(TypeError, match="snapshot_id"):
        table.rollback_to_snapshot(bad)  # type: ignore[arg-type]
    assert _rows(table) == [(1, "alice")]


def test_rollback_rejects_snapshot_id_whose_index_refuses(table: Table) -> None:
    """An object with ``__index__`` that raises TypeError (as numpy.bool_ does) is rejected, without numpy."""

    class RefusesIndex:
        def __index__(self) -> int:
            raise TypeError("not an integer")

    table.append(_make_df([1], ["alice"]))
    with pytest.raises(TypeError, match="snapshot_id must be an integer, not RefusesIndex"):
        table.rollback_to_snapshot(RefusesIndex())  # type: ignore[arg-type]
    assert _rows(table) == [(1, "alice")]


@pytest.mark.parametrize("type_name", ["bool", "bool_"])
def test_rollback_rejects_numpy_bool_lookalike(table: Table, type_name: str) -> None:
    """numpy < 2.3 bool scalars convert through ``__index__``; they are rejected by type, without numpy."""

    def index(self: object) -> int:
        return 1

    lookalike = type(type_name, (), {"__module__": "numpy", "__index__": index})
    table.append(_make_df([1], ["alice"]))
    table.append(_make_df([2], ["bob"]))
    before = len(table.snapshots())

    with pytest.raises(TypeError, match=f"snapshot_id must be an integer, not {type_name}"):
        table.rollback_to_snapshot(lookalike())

    assert _rows(table) == [(1, "alice"), (2, "bob")]
    assert len(table.snapshots()) == before


def test_rollback_numpy_snapshot_ids(table: Table) -> None:
    """numpy.bool_ is rejected; numpy integers are accepted."""
    np = pytest.importorskip("numpy")
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))

    with pytest.raises(TypeError, match="snapshot_id"):
        table.rollback_to_snapshot(np.bool_(True))
    table.rollback_to_snapshot(np.int64(target))

    assert _rows(table) == [(1, "alice")]


def test_rollback_accepts_index_objects(table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))

    table.rollback_to_snapshot(_Index(target))  # type: ignore[arg-type]

    assert _rows(table) == [(1, "alice")]


# -- Inside a transaction: refused -----------------------------------------------


@pytest.mark.parametrize("earlier_write", [None, "append", "delete"])
def test_rollback_refused_inside_transaction(catalog: Catalog, table: Table, earlier_write: str | None) -> None:
    """Time travel inside a transaction sees its own uncommitted writes, so rollback refuses."""
    table.append(_make_df([1, 2], ["alice", "bob"]))
    target = _head(table)
    table.append(_make_df([3], ["carol"]))
    before = len(table.snapshots())

    with catalog.begin_transaction() as txn:
        t = txn.load_table("rollback_tbl")
        if earlier_write == "append":
            t.append(_make_df([4], ["dave"]))
        elif earlier_write == "delete":
            t.delete("id = 1")
        expected = _rows(t)
        with pytest.raises(DucklakeError, match="inside a transaction"):
            t.rollback_to_snapshot(target)
        # The caller's transaction is untouched and still usable.
        assert txn.is_active
        assert _rows(t) == expected
        t.append(_make_df([5], ["eve"]))

    assert _temp_tables(catalog) == []
    assert len(table.snapshots()) == before + 1
    assert (5, "eve") in _rows(table)
    assert len(_rows(table)) == len(expected) + 1


def test_rollback_refused_inside_raw_begin(catalog: Catalog, table: Table) -> None:
    table.append(_make_df([1], ["alice"]))
    target = _head(table)
    table.append(_make_df([2], ["bob"]))
    conn = catalog.connection

    conn.execute("BEGIN TRANSACTION")
    table.delete("id = 2")
    with pytest.raises(DucklakeError, match="inside a transaction"):
        table.rollback_to_snapshot(target)
    assert _connection_in_transaction(conn)
    assert _rows(table) == [(1, "alice")]
    conn.execute("ROLLBACK")

    assert _rows(table) == [(1, "alice"), (2, "bob")]


def test_rollback_refused_in_transaction_with_shadowing_snapshot_id_column(catalog: Catalog) -> None:
    """A user column named snapshot_id must not let an uncommitted insert leak into the result."""
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="snapshot_id", field_type=IntegerType()),
    )
    table = catalog.create_table("shadow", schema)
    table.append(pa.table({"id": pa.array([1], pa.int32()), "snapshot_id": pa.array([1], pa.int32())}))
    target = _head(table)

    txn = catalog.begin_transaction()
    t = txn.load_table("shadow")
    t.append(pa.table({"id": pa.array([2], pa.int32()), "snapshot_id": pa.array([2], pa.int32())}))
    with pytest.raises(DucklakeError, match="inside a transaction"):
        t.rollback_to_snapshot(target)
    txn.rollback()

    assert _rows(table) == [(1, 1)]


# -- P1: rollback_to_timestamp timezone handling --------------------------------


def test_rollback_to_timestamp_naive_ts_with_aware_snapshot(table: Table) -> None:
    """Naive timestamp compared against tz-aware snapshot timestamps."""
    table.append(_make_df([1], ["alice"]))
    snap = table.current_snapshot()
    assert snap is not None

    time.sleep(0.1)
    table.append(_make_df([2], ["bob"]))

    # Use naive timestamp (no tzinfo) — rollback_to_timestamp should handle it
    naive_ts = snap.timestamp.replace(tzinfo=None) if snap.timestamp.tzinfo else snap.timestamp
    table.rollback_to_timestamp(naive_ts)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["alice"]


def test_rollback_to_timestamp_aware_ts(table: Table) -> None:
    """Aware timestamp compared against snapshot timestamps."""
    table.append(_make_df([1], ["alice"]))
    snap = table.current_snapshot()
    assert snap is not None

    time.sleep(0.1)
    table.append(_make_df([2], ["bob"]))

    # Use UTC-aware timestamp
    aware_ts = snap.timestamp.replace(tzinfo=UTC) if snap.timestamp.tzinfo is None else snap.timestamp
    table.rollback_to_timestamp(aware_ts)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["alice"]


def test_rollback_to_snapshot_then_rollback_again(table: Table) -> None:
    """Double rollback: rollback to snap2, then rollback to snap1."""
    table.append(_make_df([1], ["alice"]))
    snap1 = table.current_snapshot()
    assert snap1 is not None

    table.append(_make_df([2], ["bob"]))
    snap2 = table.current_snapshot()
    assert snap2 is not None

    table.append(_make_df([3], ["carol"]))
    assert table.scan().count() == 3

    table.rollback_to_snapshot(snap2.snapshot_id)
    assert table.scan().count() == 2

    table.rollback_to_snapshot(snap1.snapshot_id)
    result = table.scan().to_arrow()
    assert result.num_rows == 1
    assert result.column("name").to_pylist() == ["alice"]


def test_rollback_to_current_snapshot_is_noop(table: Table) -> None:
    """Rollback to current snapshot doesn't change data."""
    table.append(_make_df([1, 2], ["alice", "bob"]))
    snap = table.current_snapshot()
    assert snap is not None

    snapshots_before = len(table.snapshots())
    table.rollback_to_snapshot(snap.snapshot_id)
    result = table.scan().to_arrow()
    assert result.num_rows == 2
    assert set(result.column("name").to_pylist()) == {"alice", "bob"}
    assert len(table.snapshots()) == snapshots_before
