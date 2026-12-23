"""Tests for MaintenanceTable operations."""

from __future__ import annotations

import os
import time
from pathlib import Path

import pyarrow as pa
import pytest

from pyducklake import Catalog, Schema, Table
from pyducklake.catalog import quote_identifier
from pyducklake.maintenance import MaintenanceTable, _checkpoint_catalog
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
    )
    return catalog.create_table("maint_tbl", schema)


def _make_arrow_table(ids: list[int], names: list[str]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "name": pa.array(names, type=pa.string()),
        }
    )


# -- compact ---------------------------------------------------------------


def test_compact_no_error(table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["a", "b"]))
    table.maintenance().compact()


def test_compact_with_multiple_files(table: Table) -> None:
    for i in range(5):
        ids = list(range(i * 100, (i + 1) * 100))
        table.append(_make_arrow_table(ids, [f"n{x}" for x in ids]))
    table.maintenance().compact()
    result = table.scan().to_arrow()
    assert result.num_rows == 500


def test_compact_empty_table(table: Table) -> None:
    table.maintenance().compact()


def test_compact_with_params(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().compact(min_file_size=1024, max_file_size=1048576)


def test_compact_then_scan(table: Table) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["a", "b", "c"]))
    table.append(_make_arrow_table([4, 5], ["d", "e"]))
    table.maintenance().compact()
    result = table.scan().to_arrow()
    assert result.num_rows == 5
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 2, 3, 4, 5]


# -- rewrite_data_files ----------------------------------------------------


def test_rewrite_data_files_no_error(table: Table) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["a", "b", "c"]))
    table.delete("id = 1")
    table.maintenance().rewrite_data_files()


def test_rewrite_data_files_after_delete(table: Table) -> None:
    table.append(_make_arrow_table([1, 2, 3, 4, 5], ["a", "b", "c", "d", "e"]))
    table.delete("id <= 3")
    table.maintenance().rewrite_data_files()
    result = table.scan().to_arrow()
    assert result.num_rows == 2
    ids = sorted(result.column("id").to_pylist())
    assert ids == [4, 5]


def test_rewrite_data_files_with_threshold(table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["a", "b"]))
    table.maintenance().rewrite_data_files(delete_threshold=0.5)


# -- expire_snapshots ------------------------------------------------------


def test_expire_snapshots_no_error(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().expire_snapshots()


def test_expire_snapshots_with_versions(table: Table) -> None:
    """Keep the two newest surviving snapshots, even with a gap between their IDs."""
    table.append(_make_arrow_table([1], ["a"]))
    table.append(_make_arrow_table([2], ["b"]))
    middle = table.snapshots()[-2].snapshot_id
    table.catalog.connection.execute(
        "CALL ducklake_expire_snapshots(?, versions := [?::UBIGINT])", [table.catalog.name, middle]
    )
    before = table.snapshots()

    table.maintenance().expire_snapshots(versions=2, dry_run=True)
    assert table.snapshots() == before
    table.maintenance().expire_snapshots(versions=2)
    assert table.snapshots() == before[-2:]
    assert _rows(table) == [(1, "a"), (2, "b")]


def test_expire_snapshots_enough_versions_to_keep_all(table: Table) -> None:
    before = table.snapshots()
    table.maintenance().expire_snapshots(versions=len(before))
    table.maintenance().expire_snapshots(versions=len(before) + 1)
    assert table.snapshots() == before


@pytest.mark.parametrize("versions", [0, -1])
def test_expire_snapshots_rejects_nonpositive_versions(table: Table, versions: int) -> None:
    before = table.snapshots()
    with pytest.raises(ValueError, match="versions"):
        table.maintenance().expire_snapshots(versions=versions)
    assert table.snapshots() == before


@pytest.mark.parametrize("versions", [True, 1.5, "2"])
def test_expire_snapshots_rejects_noninteger_versions(table: Table, versions: object) -> None:
    with pytest.raises(TypeError, match="versions"):
        table.maintenance().expire_snapshots(versions=versions)  # type: ignore[arg-type]


def test_expire_snapshots_accepts_index_integer(table: Table) -> None:
    """Any integer-like object implementing __index__ (e.g. numpy.int64) is accepted."""
    import numpy as np

    table.append(_make_arrow_table([1], ["a"]))
    table.append(_make_arrow_table([2], ["b"]))
    before = table.snapshots()

    table.maintenance().expire_snapshots(versions=np.int64(2))  # type: ignore[arg-type]
    assert table.snapshots() == before[-2:]


def test_expire_snapshots_catalog_wide_two_tables(catalog: Catalog, table: Table) -> None:
    """Commits to table B push table A's last change out of newest N; table A still reads current rows."""
    table.append(_make_arrow_table([1, 2], ["a", "b"]))
    other_schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
    )
    other = catalog.create_table("other_tbl", other_schema)
    other.append(_make_arrow_table([10], ["x"]))
    other.append(_make_arrow_table([20], ["y"]))
    other.append(_make_arrow_table([30], ["z"]))
    before = table.snapshots()

    table.maintenance().expire_snapshots(versions=2)

    assert table.snapshots() == before[-2:]
    assert _rows(table) == [(1, "a"), (2, "b")]
    assert _rows(other) == [(10, "x"), (20, "y"), (30, "z")]


def test_expire_snapshots_batches_in_ascending_order(table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    """Large expirations run in ascending batches without ever including the kept snapshots."""
    import pyducklake.maintenance as maint_mod

    for i in range(5):
        table.append(_make_arrow_table([i], [f"n{i}"]))
    before = table.snapshots()
    expected_to_expire = [s.snapshot_id for s in before[:-2]]
    kept_ids = {s.snapshot_id for s in before[-2:]}

    monkeypatch.setattr(maint_mod, "_EXPIRE_SNAPSHOT_BATCH_SIZE", 2)

    real_conn = table.catalog.connection
    batches: list[list[int]] = []

    class _SpyConn:
        def execute(self, sql: str, params: object = None) -> object:
            if "ducklake_expire_snapshots" in sql and isinstance(params, list):
                batches.append(list(params[1]))
            if params is None:
                return real_conn.execute(sql)
            return real_conn.execute(sql, params)

        def __getattr__(self, name: str) -> object:
            return getattr(real_conn, name)

    monkeypatch.setattr(table.catalog, "_conn", _SpyConn())

    table.maintenance().expire_snapshots(versions=2)

    assert len(batches) > 1
    assert all(len(b) <= 2 for b in batches)
    assert [sid for batch in batches for sid in batch] == expected_to_expire
    assert all(kept_ids.isdisjoint(batch) for batch in batches)
    assert table.snapshots() == before[-2:]


def test_catalog_snapshot_ids_handles_missing_metadata(catalog: Catalog, monkeypatch: pytest.MonkeyPatch) -> None:
    import duckdb

    def _raise(_sql: str) -> list[tuple[object, ...]]:
        raise duckdb.CatalogException("missing metadata")

    monkeypatch.setattr(catalog, "fetchall", _raise)
    assert catalog.snapshot_ids() == []


def test_expire_snapshots_dry_run(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    snapshots_before = table.snapshots()
    table.maintenance().expire_snapshots(dry_run=True)
    snapshots_after = table.snapshots()
    assert len(snapshots_after) == len(snapshots_before)


# -- cleanup_files ---------------------------------------------------------


def test_cleanup_files_no_error(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().cleanup_files()


def test_cleanup_files_dry_run(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().cleanup_files(dry_run=True)


# -- delete_orphaned_files -------------------------------------------------


def test_delete_orphaned_files_no_error(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().delete_orphaned_files()


def test_delete_orphaned_files_dry_run(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().delete_orphaned_files(dry_run=True)


# -- checkpoint ------------------------------------------------------------


def test_checkpoint_no_error(table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().checkpoint()


def test_checkpoint_preserves_data(table: Table) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["a", "b", "c"]))
    table.maintenance().checkpoint()
    result = table.scan().to_arrow()
    assert result.num_rows == 3
    ids = sorted(result.column("id").to_pylist())
    assert ids == [1, 2, 3]


def _snapshot_ids(catalog: Catalog) -> set[int]:
    rows = catalog.connection.execute(
        f"SELECT snapshot_id FROM {quote_identifier(catalog.name)}.snapshots()"
    ).fetchall()
    return {int(r[0]) for r in rows}


def _rows(table: Table, snapshot_id: int | None = None) -> list[tuple[object, ...]]:
    # Reads the data files; scan().count() is answered from metadata alone.
    result = table.scan(snapshot_id=snapshot_id).to_arrow()
    return sorted(zip(result.column("id").to_pylist(), result.column("name").to_pylist(), strict=True), key=repr)


def _plant_orphan(data_dir: Path, age_seconds: float) -> Path:
    orphan = data_dir / "orphan.parquet"
    orphan.write_bytes(b"not referenced by the catalog")
    mtime = time.time() - age_seconds
    os.utime(orphan, (mtime, mtime))
    return orphan


def _append_range(table: Table, start: int, stop: int) -> None:
    ids = list(range(start, stop))
    table.append(_make_arrow_table(ids, [f"n{x}" for x in ids]))


def test_checkpoint_flushes_inlined_data(table: Table) -> None:
    # Appends under the inlining row limit live in the catalog, not in files.
    table.append(_make_arrow_table([1, 2], ["a", "b"]))
    table.append(_make_arrow_table([3], ["c"]))
    assert table.inspect().files().num_rows == 0
    table.maintenance().checkpoint()
    assert table.inspect().files().num_rows == 1
    assert _rows(table) == [(1, "a"), (2, "b"), (3, "c")]


def test_checkpoint_merges_adjacent_files(table: Table) -> None:
    for i in range(4):
        _append_range(table, i * 100, (i + 1) * 100)
    assert table.inspect().files().num_rows == 4
    before = _rows(table)
    table.maintenance().checkpoint()
    assert table.inspect().files().num_rows == 1
    assert _rows(table) == before
    assert len(before) == 400


def test_checkpoint_rewrites_files_past_rewrite_delete_threshold(catalog: Catalog, table: Table) -> None:
    catalog.set_option("rewrite_delete_threshold", "0.1")
    _append_range(table, 0, 1000)
    table.delete("id < 500")
    assert table.inspect().files().column("delete_file").null_count == 0
    before = _rows(table)
    table.maintenance().checkpoint()
    files = table.inspect().files()
    assert files.num_rows == 1
    assert files.column("delete_file").null_count == 1
    assert _rows(table) == before


def test_checkpoint_cleans_up_scheduled_files_older_than_delete_older_than(
    tmp_path: Path, catalog: Catalog, table: Table
) -> None:
    for i in range(4):
        _append_range(table, i * 100, (i + 1) * 100)
    table.maintenance().checkpoint()  # merge schedules the four source files for deletion
    meta = f"{quote_identifier('__ducklake_metadata_' + catalog.name)}.ducklake_files_scheduled_for_deletion"
    scheduled = sorted(str(r[0]) for r in catalog.connection.execute(f"SELECT path FROM {meta}").fetchall())
    assert len(scheduled) == 4
    data_dir = tmp_path / "data"
    # Scheduled moments ago: younger than the 2-day default, so kept.
    assert all((data_dir / p).exists() for p in scheduled)

    aged, young = scheduled[:2], scheduled[2:]
    placeholders = ", ".join("?" * len(aged))
    catalog.connection.execute(
        f"UPDATE {meta} SET schedule_start = schedule_start - INTERVAL 3 DAYS WHERE path IN ({placeholders})",
        aged,
    )
    table.maintenance().checkpoint()
    assert not any((data_dir / p).exists() for p in aged)
    assert all((data_dir / p).exists() for p in young)


def test_checkpoint_keeps_snapshots_without_expire_older_than(catalog: Catalog, table: Table) -> None:
    for i in range(3):
        table.append(_make_arrow_table([i], [f"n{i}"]))
    before = _snapshot_ids(catalog)
    table.maintenance().checkpoint()
    assert before <= _snapshot_ids(catalog)


def test_checkpoint_preserves_time_travel_with_default_options(catalog: Catalog, table: Table) -> None:
    created = max(_snapshot_ids(catalog))
    table.append(_make_arrow_table([1, 2], ["a", "b"]))  # inlined
    _append_range(table, 100, 300)  # data file
    _append_range(table, 300, 500)  # data file
    table.delete("id = 2 OR id >= 400")
    table.append(_make_arrow_table([3], ["c"]))  # inlined
    history = {sid: _rows(table, sid) for sid in _snapshot_ids(catalog) if sid >= created}
    assert len(history) == 6  # create + 5 writes
    table.maintenance().checkpoint()
    assert {sid: _rows(table, sid) for sid in history} == history


def test_checkpoint_expires_snapshots_per_expire_older_than(catalog: Catalog, table: Table) -> None:
    for i in range(3):
        table.append(_make_arrow_table([i], [f"n{i}"]))
    catalog.set_option("expire_older_than", "1 millisecond")
    time.sleep(0.05)
    before = _snapshot_ids(catalog)
    table.maintenance().checkpoint()
    assert len(_snapshot_ids(catalog)) < len(before)
    assert _rows(table) == [(0, "n0"), (1, "n1"), (2, "n2")]


def test_checkpoint_deletes_orphans_older_than_default(tmp_path: Path, table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    orphan = _plant_orphan(tmp_path / "data", age_seconds=30 * 86400)
    table.maintenance().checkpoint()
    assert not orphan.exists()


def test_checkpoint_keeps_recent_orphans_by_default(tmp_path: Path, table: Table) -> None:
    table.append(_make_arrow_table([1], ["a"]))
    orphan = _plant_orphan(tmp_path / "data", age_seconds=3600)
    table.maintenance().checkpoint()
    assert orphan.exists()


def test_checkpoint_catalog_name_needing_quotes(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    cat = Catalog('odd"name', str(tmp_path / "meta.duckdb"), data_path=str(data_dir))
    schema = Schema(NestedField(field_id=1, name="id", field_type=IntegerType(), required=True))
    tbl = cat.create_table("t", schema)
    tbl.append(pa.table({"id": pa.array([1, 2], type=pa.int32())}))
    tbl.maintenance().checkpoint()
    assert tbl.inspect().files().num_rows == 1


def test_checkpoint_catalog_helper_matches_table_checkpoint(catalog: Catalog, table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["a", "b"]))
    _checkpoint_catalog(catalog)
    assert table.inspect().files().num_rows == 1
    assert _rows(table) == [(1, "a"), (2, "b")]


# -- misc ------------------------------------------------------------------


def test_maintenance_method_returns_maintenance_table(table: Table) -> None:
    m = table.maintenance()
    assert isinstance(m, MaintenanceTable)


@pytest.mark.duckdb15
def test_compact_max_compacted_files(table: Table) -> None:
    """compact with max_compacted_files param should not error."""
    for i in range(5):
        table.append(_make_arrow_table([i], [f"n{i}"]))
    table.maintenance().compact(max_compacted_files=3)


def test_rewrite_then_scan_values(table: Table) -> None:
    """Rewrite after deletes; verify actual row VALUES, not just count."""
    table.append(_make_arrow_table([1, 2, 3, 4, 5], ["a", "b", "c", "d", "e"]))
    table.delete("id IN (2, 4)")
    table.maintenance().rewrite_data_files()

    result = table.scan().to_arrow()
    ids = sorted(result.column("id").to_pylist())
    names = sorted(result.column("name").to_pylist())
    assert ids == [1, 3, 5]
    assert names == ["a", "c", "e"]


def test_expire_then_time_travel(table: Table) -> None:
    """After expiring old snapshots, some snapshots are removed.

    Ducklake may still allow time-travel to data snapshots whose files
    haven't been cleaned up, so we verify the snapshot count decreases
    rather than asserting a hard failure on time-travel.
    """
    table.append(_make_arrow_table([1], ["a"]))
    table.append(_make_arrow_table([2], ["b"]))
    table.append(_make_arrow_table([3], ["c"]))

    snapshots_before = table.snapshots()

    # Expire keeping only 1 version
    table.maintenance().expire_snapshots(versions=1)

    snapshots_after = table.snapshots()
    assert snapshots_after == snapshots_before[-1:]


# -- P1: expire_snapshots with older_than param --------------------------------


def test_expire_snapshots_with_older_than(table: Table) -> None:
    """expire_snapshots with older_than string should not error."""
    table.append(_make_arrow_table([1], ["a"]))
    table.append(_make_arrow_table([2], ["b"]))
    # Use a future timestamp so nothing gets expired
    table.maintenance().expire_snapshots(older_than="2099-01-01 00:00:00")
    # Data should still be accessible
    assert table.scan().count() == 2


def test_expire_snapshots_with_older_than_and_versions(table: Table) -> None:
    """older_than and versions are mutually exclusive (ducklake rejects both together)."""
    table.append(_make_arrow_table([1], ["a"]))
    table.append(_make_arrow_table([2], ["b"]))
    table.append(_make_arrow_table([3], ["c"]))
    with pytest.raises(ValueError, match="mutually exclusive"):
        table.maintenance().expire_snapshots(older_than="2099-01-01 00:00:00", versions=1)
    assert table.scan().count() == 3


def test_cleanup_files_with_older_than(table: Table) -> None:
    """cleanup_files with older_than param."""
    table.append(_make_arrow_table([1], ["a"]))
    table.maintenance().cleanup_files(older_than="2099-01-01 00:00:00")


# -- SQL injection: older_than with quotes -----------------------------------


def test_maintenance_older_than_with_quotes(table: Table) -> None:
    """older_than with quotes is rejected by format validation."""
    table.append(_make_arrow_table([1], ["a"]))
    with pytest.raises(ValueError, match="Invalid older_than"):
        table.maintenance().expire_snapshots(older_than="2099-01-01'; DROP TABLE --")

    with pytest.raises(ValueError, match="Invalid older_than"):
        table.maintenance().cleanup_files(older_than="2099-01-01'; DROP TABLE --")
