"""Tests for CDC (Change Data Capture) methods on Table."""

from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from enum import IntEnum
from pathlib import Path

import pyarrow as pa
import pytest

from pyducklake import Catalog, Schema, Table
from pyducklake.cdc import ChangeSet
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
    return catalog.create_table("cdc_tbl", schema)


def _make_arrow_table(ids: list[int], names: list[str | None]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "name": pa.array(names, type=pa.string()),
        }
    )


# ---------------------------------------------------------------------------
# 1-8: Basic snapshot-based tests
# ---------------------------------------------------------------------------


def test_table_insertions_returns_changeset(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    assert isinstance(result, ChangeSet)


def test_table_insertions_to_arrow(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    arrow = result.to_arrow()
    assert isinstance(arrow, pa.Table)
    assert arrow.num_rows == 1


def test_table_insertions_data(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_insertions(start, snap_after.snapshot_id)
    assert result.num_rows == 2
    assert sorted(result.to_arrow().column("id").to_pylist()) == [1, 2]


def test_table_deletions_data(table: Table) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.delete("id = 2")
    snap_after_delete = table.current_snapshot()
    assert snap_after_delete is not None

    result = table.table_deletions(snap_after_insert.snapshot_id, snap_after_delete.snapshot_id)
    assert result.num_rows == 1
    assert result.to_arrow().column("id").to_pylist() == [2]


def test_table_changes_data(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    table.delete("id = 1")
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(start, snap_after.snapshot_id)
    assert result.num_rows >= 2
    assert "change_type" in result.column_names
    change_types = set(result.to_arrow().column("change_type").to_pylist())
    assert "insert" in change_types
    assert "delete" in change_types


def test_table_changes_default_end(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_changes(start)
    assert result.num_rows >= 1


def test_table_insertions_default_end(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    assert result.num_rows == 1


def test_table_deletions_default_end(table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None
    table.delete("id = 2")
    result = table.table_deletions(snap_after_insert.snapshot_id)
    assert result.num_rows == 1
    assert result.to_arrow().column("id").to_pylist() == [2]


# ---------------------------------------------------------------------------
# 9-12: Timestamp-based bounds
# ---------------------------------------------------------------------------


def test_table_changes_timestamp_bounds(table: Table) -> None:
    # Get the create-table snapshot as start
    snap_start = table.current_snapshot()
    assert snap_start is not None
    start_time = snap_start.timestamp

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    table.delete("id = 1")

    snap_after = table.current_snapshot()
    assert snap_after is not None
    end_time = snap_after.timestamp

    result = table.table_changes(start_time=start_time, end_time=end_time)
    assert result.num_rows >= 2
    change_types = set(result.to_arrow().column("change_type").to_pylist())
    assert "insert" in change_types
    assert "delete" in change_types


def test_table_insertions_timestamp_bounds(table: Table) -> None:
    snap_start = table.current_snapshot()
    assert snap_start is not None
    start_time = snap_start.timestamp

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))

    snap_after = table.current_snapshot()
    assert snap_after is not None
    end_time = snap_after.timestamp

    result = table.table_insertions(start_time=start_time, end_time=end_time)
    assert result.num_rows == 2


def test_table_insertions_with_aware_bounds(catalog: Catalog, table: Table) -> None:
    catalog.connection.execute("SET TimeZone = 'UTC'")
    start = table.current_snapshot()
    assert start is not None
    table.append(_make_arrow_table([1], ["alice"]))
    end = table.current_snapshot()
    assert end is not None
    table.append(_make_arrow_table([2], ["bob"]))

    offset = timezone(timedelta(hours=5, minutes=30))
    result = table.table_insertions(
        start_time=start.timestamp.astimezone(offset),
        end_time=end.timestamp.astimezone(offset),
    )
    assert result.to_arrow().column("id").to_pylist() == [1]


_SQL_PAYLOAD = "1970-01-01 00:00:00+00'::TIMESTAMPTZ, now()) --"


class _SneakyDatetime(datetime):
    """A datetime subclass whose string renderings carry SQL."""

    def isoformat(self, sep: str = "T", timespec: str = "auto") -> str:
        return _SQL_PAYLOAD

    def __str__(self) -> str:
        return _SQL_PAYLOAD

    def __format__(self, format_spec: str) -> str:
        return _SQL_PAYLOAD


def _sneaky(value: datetime) -> _SneakyDatetime:
    return _SneakyDatetime(
        value.year,
        value.month,
        value.day,
        value.hour,
        value.minute,
        value.second,
        value.microsecond,
        value.tzinfo,
        fold=value.fold,
    )


def test_cdc_datetime_subclass_cannot_inject_sql(table: Table) -> None:
    """A datetime subclass with its own isoformat must not control the SQL text, for either bound."""
    start = table.current_snapshot()
    assert start is not None
    table.append(_make_arrow_table([1], ["alice"]))
    end = table.current_snapshot()
    assert end is not None
    table.append(_make_arrow_table([2], ["bob"]))

    for fn in (table.table_insertions, table.table_deletions, table.table_changes):
        expected = fn(start_time=start.timestamp, end_time=end.timestamp).to_arrow()
        sneaky_start = fn(start_time=_sneaky(start.timestamp), end_time=end.timestamp).to_arrow()
        sneaky_end = fn(start_time=start.timestamp, end_time=_sneaky(end.timestamp)).to_arrow()
        assert sneaky_start.equals(expected), fn.__name__
        assert sneaky_end.equals(expected), fn.__name__
    ids = table.table_insertions(start_time=start.timestamp, end_time=end.timestamp).to_arrow()
    assert ids.column("id").to_pylist() == [1]


def test_cdc_timestamp_normalizes_to_plain_datetime() -> None:
    """Accepted timestamps become exact datetimes with the same fields, tzinfo and fold."""
    tz = timezone(timedelta(hours=-3))
    for original in (
        _SneakyDatetime(2024, 11, 3, 1, 30, 15, 123456, tz, fold=1),
        _SneakyDatetime(2024, 11, 3, 1, 30, 15, 123456, None, fold=1),
    ):
        for name in ("start_time", "end_time"):
            result = Table._cdc_timestamp(name, original)
            assert type(result) is datetime
            assert result == original
            assert result.tzinfo is original.tzinfo
            assert result.fold == 1
            assert result.isoformat() == datetime.isoformat(original)


def test_cdc_hostile_tzinfo_cannot_inject_sql(table: Table) -> None:
    """A tzinfo whose names and offset type render SQL cannot reach the SQL text."""

    class SneakyDelta(timedelta):
        def __str__(self) -> str:
            return _SQL_PAYLOAD

        def __repr__(self) -> str:
            return _SQL_PAYLOAD

    class SneakyTz(tzinfo):
        def utcoffset(self, dt: datetime | None) -> timedelta:
            return SneakyDelta(0)

        def dst(self, dt: datetime | None) -> timedelta:
            return SneakyDelta(0)

        def tzname(self, dt: datetime | None) -> str:
            return _SQL_PAYLOAD

    start = table.current_snapshot()
    assert start is not None
    table.append(_make_arrow_table([1], ["alice"]))
    end = table.current_snapshot()
    assert end is not None
    table.append(_make_arrow_table([2], ["bob"]))

    start_utc = start.timestamp.astimezone(UTC)
    end_utc = end.timestamp.astimezone(UTC)
    expected = table.table_insertions(start_time=start_utc, end_time=end_utc).to_arrow()
    assert expected.column("id").to_pylist() == [1]
    hostile_start = start_utc.replace(tzinfo=SneakyTz())
    hostile_end = end_utc.replace(tzinfo=SneakyTz())
    assert table.table_insertions(start_time=hostile_start, end_time=end_utc).to_arrow().equals(expected)
    assert table.table_insertions(start_time=start_utc, end_time=hostile_end).to_arrow().equals(expected)
    assert (
        table.table_insertions(start_time=_sneaky(hostile_start), end_time=_sneaky(hostile_end))
        .to_arrow()
        .equals(expected)
    )


def test_table_changes_mixed_bounds_raises(table: Table) -> None:
    with pytest.raises(ValueError, match="Cannot mix"):
        table.table_changes(
            start_snapshot=1,
            end_time=datetime.now(tz=UTC),
        )


def test_table_changes_no_bounds_raises(table: Table) -> None:
    with pytest.raises(ValueError, match="Must provide"):
        table.table_changes()


def test_validate_cdc_bounds_returns_validated_bounds() -> None:
    """The validator hands back both bounds so the SQL builder never sees an unchecked value."""
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    ts2 = datetime(2024, 1, 2, tzinfo=UTC)
    snap = Table._validate_cdc_bounds(7, None, None, None)
    assert (snap.start, snap.end) == (7, None)
    snap = Table._validate_cdc_bounds(7, 9, None, None)
    assert (snap.start, snap.end) == (7, 9)
    assert type(snap.start) is int
    assert type(snap.end) is int
    times = Table._validate_cdc_bounds(None, None, ts, None)
    assert (times.start, times.end) == (ts, None)
    times = Table._validate_cdc_bounds(None, None, ts, ts2)
    assert (times.start, times.end) == (ts, ts2)


def _int_like_converters() -> list[tuple[str, Callable[[int], object]]]:
    converters: list[tuple[str, Callable[[int], object]]] = [
        ("int", int),
        ("IntEnum", lambda v: IntEnum("Snap", {"S": v}).S),
    ]
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    converters.append(("np.int64", lambda v: np.int64(v)))
    converters.append(("np.uint64", lambda v: np.uint64(v)))
    converters.append(("np.int32", lambda v: np.int32(v)))
    converters.append(("pandas.iloc", lambda v: pd.Series([v]).iloc[0]))
    return converters


def test_cdc_snapshot_bounds_accept_int_like_values(table: Table) -> None:
    """Integer-like snapshot ids (numpy, pandas, IntEnum) are accepted as plain ints."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after = table.current_snapshot()
    assert snap_after is not None
    end = snap_after.snapshot_id
    table.append(_make_arrow_table([3], ["carol"]))

    expected = sorted(table.table_insertions(start, end).to_arrow().column("id").to_pylist())
    assert expected == [1, 2]
    for name, convert in _int_like_converters():
        for fn in (table.table_insertions, table.table_deletions, table.table_changes):
            result = fn(convert(start), convert(end))  # type: ignore[arg-type]
            plain = fn(start, end)
            assert result.to_arrow().equals(plain.to_arrow()), name
        ids = sorted(table.table_insertions(convert(start), convert(end)).to_arrow().column("id").to_pylist())  # type: ignore[arg-type]
        assert ids == expected, name


def test_cdc_int_subclass_cannot_inject_sql(table: Table) -> None:
    """An int subclass with its own __format__ must not control the SQL text."""

    class Sneaky(int):
        def __format__(self, format_spec: str) -> str:
            return "0::BIGINT, 0::BIGINT) --"

        def __str__(self) -> str:
            return "0::BIGINT, 0::BIGINT) --"

    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    snap_after = table.current_snapshot()
    assert snap_after is not None
    end = snap_after.snapshot_id

    expected = table.table_insertions(start, end).to_arrow()
    assert expected.num_rows == 1
    assert table.table_insertions(Sneaky(start), end).to_arrow().equals(expected)
    assert table.table_insertions(start, Sneaky(end)).to_arrow().equals(expected)


def test_cdc_query_without_start_snapshot_raises(table: Table) -> None:
    with pytest.raises(ValueError, match="start_snapshot is required"):
        table._cdc_query("ducklake_table_insertions", None, 5)


@pytest.mark.parametrize("bad", [True, "0", 1.5, Decimal(1), "0::BIGINT, 1::BIGINT) --"])
def test_cdc_non_int_snapshot_bound_raises(table: Table, bad: object) -> None:
    with pytest.raises(TypeError, match="start_snapshot must be an int"):
        table.table_insertions(bad)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="end_snapshot must be an int"):
        table.table_insertions(0, bad)  # type: ignore[arg-type]


def test_cdc_numpy_bool_snapshot_bound_raises(table: Table) -> None:
    np = pytest.importorskip("numpy")
    with pytest.raises(TypeError, match="start_snapshot must be an int"):
        table.table_insertions(np.bool_(True))
    with pytest.raises(TypeError, match="end_snapshot must be an int"):
        table.table_insertions(0, np.bool_(True))


@pytest.mark.parametrize("type_name", ["bool", "bool_"])
def test_cdc_numpy_bool_lookalike_snapshot_bound_raises(table: Table, type_name: str) -> None:
    """numpy < 2.3 bool scalars convert through ``__index__``; they are rejected by type, without numpy."""

    def index(self: object) -> int:
        return 1

    lookalike = type(type_name, (), {"__module__": "numpy", "__index__": index})

    with pytest.raises(TypeError, match=f"start_snapshot must be an int snapshot id, got {type_name}"):
        table.table_insertions(lookalike())  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=f"end_snapshot must be an int snapshot id, got {type_name}"):
        table.table_insertions(0, lookalike())  # type: ignore[arg-type]


def test_cdc_snapshot_bound_whose_index_refuses_raises(table: Table) -> None:
    """An object with ``__index__`` that raises TypeError (as numpy.bool_ does) is rejected, without numpy."""

    class RefusesIndex:
        def __index__(self) -> int:
            raise TypeError("not an integer")

    with pytest.raises(TypeError, match="start_snapshot must be an int snapshot id, got RefusesIndex"):
        table.table_insertions(RefusesIndex())  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="end_snapshot must be an int snapshot id, got RefusesIndex"):
        table.table_insertions(0, RefusesIndex())  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", ["2024-01-01", date(2024, 1, 1), 0])
def test_cdc_non_datetime_time_bound_raises(table: Table, bad: object) -> None:
    with pytest.raises(TypeError, match="start_time must be a datetime"):
        table.table_insertions(start_time=bad)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="end_time must be a datetime"):
        table.table_insertions(start_time=datetime.now(tz=UTC), end_time=bad)  # type: ignore[arg-type]


def test_cdc_bound_checks_survive_python_O(tmp_path: Path) -> None:
    """The bound checks must not depend on assert statements, which python -O strips."""
    script = textwrap.dedent(
        """
        import os, sys
        from pyducklake import Catalog, Schema
        from pyducklake.types import IntegerType, NestedField

        if not sys.flags.optimize:
            sys.exit("not running under -O")
        root = sys.argv[1]
        os.makedirs(os.path.join(root, "data"))
        cat = Catalog("c", os.path.join(root, "meta.duckdb"), data_path=os.path.join(root, "data"))
        tbl = cat.create_table(
            "t", Schema(NestedField(field_id=1, name="id", field_type=IntegerType(), required=True))
        )
        cases = [
            (lambda: tbl._cdc_query("ducklake_table_insertions", None, 5), ValueError),
            (lambda: tbl.table_insertions(end_snapshot=5), ValueError),
            (lambda: tbl.table_insertions(True), TypeError),
            (lambda: tbl.table_insertions("0"), TypeError),
            (lambda: tbl.table_insertions(start_time="2024-01-01"), TypeError),
        ]
        for i, (call, exc) in enumerate(cases):
            try:
                call()
            except exc:
                continue
            except Exception as e:
                sys.exit(f"case {i}: expected {exc.__name__}, got {type(e).__name__}: {e}")
            sys.exit(f"case {i}: expected {exc.__name__}, nothing raised")
        """
    )
    proc = subprocess.run(
        [sys.executable, "-O", "-c", script, str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr


# ---------------------------------------------------------------------------
# 13-14: Column projection
# ---------------------------------------------------------------------------


def test_table_changes_column_projection(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    result = table.table_changes(start, columns=["id"])

    cols = result.column_names
    # Must have metadata cols + projected col
    assert "snapshot_id" in cols
    assert "rowid" in cols
    assert "change_type" in cols
    assert "id" in cols
    assert "name" not in cols


def test_table_insertions_column_projection(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    result = table.table_insertions(start, columns=["id"])

    cols = result.column_names
    # insertions have no metadata columns, just the projected data column
    assert "id" in cols
    assert "name" not in cols


def test_change_projection_preserves_schema_for_an_empty_result(table: Table) -> None:
    start = table.current_snapshot()
    assert start is not None
    table.append(_make_arrow_table([1, 2], [None, "bob"]))
    columns = ["name", "id"]
    data = table.table_changes(start.snapshot_id, columns=columns).to_arrow()
    empty = table.table_changes(start.snapshot_id, columns=columns, filter_expr="id < 0").to_arrow()
    assert data.column_names == ["snapshot_id", "rowid", "change_type", "name", "id"]
    assert data.column("name").null_count == 1
    assert empty.num_rows == 0
    assert empty.schema == data.schema


# ---------------------------------------------------------------------------
# 15-16: Predicate pushdown
# ---------------------------------------------------------------------------


def test_table_changes_filter_expr(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"]))
    result = table.table_changes(start, filter_expr="id > 2")

    ids = result.to_arrow().column("id").to_pylist()
    assert all(i > 2 for i in ids)
    assert len(ids) >= 1


def test_table_insertions_filter_expr(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"]))
    result = table.table_insertions(start, filter_expr="id > 2")

    ids = result.to_arrow().column("id").to_pylist()
    assert ids == [3]


# ---------------------------------------------------------------------------
# 17-21: ChangeSet filtering
# ---------------------------------------------------------------------------


def test_changeset_inserts(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    table.delete("id = 1")

    result = table.table_changes(start)
    ins = result.inserts()
    assert all(ct == "insert" for ct in ins.column("change_type").to_pylist())


def test_changeset_deletes(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    table.delete("id = 1")

    result = table.table_changes(start)
    dels = result.deletes()
    assert all(ct == "delete" for ct in dels.column("change_type").to_pylist())
    assert dels.num_rows >= 1


def test_changeset_update_preimages(table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.upsert(_make_arrow_table([1], ["alice_v2"]), join_cols=["id"])
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(snap_after_insert.snapshot_id, snap_after.snapshot_id)
    pre = result.update_preimages()
    assert pre.num_rows >= 1
    assert all(ct == "update_preimage" for ct in pre.column("change_type").to_pylist())


def test_changeset_update_postimages(table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.upsert(_make_arrow_table([1], ["alice_v2"]), join_cols=["id"])
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(snap_after_insert.snapshot_id, snap_after.snapshot_id)
    post = result.update_postimages()
    assert post.num_rows >= 1
    assert all(ct == "update_postimage" for ct in post.column("change_type").to_pylist())


def test_changeset_summary(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    table.delete("id = 1")

    result = table.table_changes(start)
    summary = result.summary()
    assert isinstance(summary, dict)
    assert "insert" in summary
    assert "delete" in summary
    assert summary["insert"] >= 1
    assert summary["delete"] >= 1


# ---------------------------------------------------------------------------
# 22-26: Update correlation
# ---------------------------------------------------------------------------


def test_changeset_updates_paired(table: Table) -> None:
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.upsert(_make_arrow_table([1], ["alice_v2"]), join_cols=["id"])
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(snap_after_insert.snapshot_id, snap_after.snapshot_id)
    pairs = result.updates()
    assert len(pairs) >= 1
    for pre, post in pairs:
        assert pre["rowid"] == post["rowid"]


def test_changeset_updates_multiple(table: Table) -> None:
    table.append(_make_arrow_table([1, 2, 3], ["alice", "bob", "carol"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.upsert(
        _make_arrow_table([1, 2], ["alice_v2", "bob_v2"]),
        join_cols=["id"],
    )
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(snap_after_insert.snapshot_id, snap_after.snapshot_id)
    pairs = result.updates()
    assert len(pairs) >= 2
    for pre, post in pairs:
        assert pre["rowid"] == post["rowid"]


def test_changeset_updates_empty(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))

    result = table.table_changes(start)
    pairs = result.updates()
    assert pairs == []


@pytest.fixture(params=["inlined", "parquet"])
def storage_table(request: pytest.FixtureRequest, catalog: Catalog) -> Table:
    """The CDC table, with rows either inlined in the catalog or written to Parquet files."""
    if request.param == "parquet":
        catalog.set_option("data_inlining_row_limit", "0")
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
    )
    return catalog.create_table("cdc_storage_tbl", schema)


def _names(pairs: list[tuple[dict[str, object], dict[str, object]]]) -> list[tuple[object, object]]:
    return [(old["name"], new["name"]) for old, new in pairs]


def test_changeset_updates_same_row_across_snapshots(storage_table: Table) -> None:
    """Each update of a repeatedly updated row pairs its own pre- and post-image (issue #121)."""
    storage_table.append(_make_arrow_table([1, 2], ["v0", "b"]))
    start = storage_table.current_snapshot()
    assert start is not None
    for k in range(1, 4):
        storage_table.upsert(_make_arrow_table([1], [f"v{k}"]), join_cols=["id"])

    pairs = storage_table.table_changes(start.snapshot_id + 1).updates()

    assert _names(pairs) == [("v0", "v1"), ("v1", "v2"), ("v2", "v3")]
    snapshot_ids = [new["snapshot_id"] for _, new in pairs]
    assert snapshot_ids == sorted(snapshot_ids)
    assert len(set(snapshot_ids)) == 3
    for old, new in pairs:
        assert (old["snapshot_id"], old["rowid"]) == (new["snapshot_id"], new["rowid"])
        assert old["change_type"] == "update_preimage"
        assert new["change_type"] == "update_postimage"


def test_changeset_updates_ordered_by_snapshot_then_rowid(storage_table: Table) -> None:
    storage_table.append(_make_arrow_table([1, 2, 3], ["a0", "b0", "c0"]))
    start = storage_table.current_snapshot()
    assert start is not None
    storage_table.upsert(_make_arrow_table([3, 1, 2], ["c1", "a1", "b1"]), join_cols=["id"])
    storage_table.upsert(_make_arrow_table([2, 1], ["b2", "a2"]), join_cols=["id"])

    pairs = storage_table.table_changes(start.snapshot_id + 1).updates()

    keys = [(new["snapshot_id"], new["rowid"]) for _, new in pairs]
    assert keys == sorted(keys)
    assert _names(pairs) == [("a0", "a1"), ("b0", "b1"), ("c0", "c1"), ("a1", "a2"), ("b1", "b2")]


def test_changeset_updates_same_row_twice_in_one_transaction(storage_table: Table, catalog: Catalog) -> None:
    """DuckLake collapses repeated updates within one snapshot into a single pre/post pair."""
    storage_table.append(_make_arrow_table([1, 2], ["a0", "b0"]))
    start = storage_table.current_snapshot()
    assert start is not None
    conn = catalog.connection
    conn.execute("BEGIN")
    conn.execute("UPDATE test_cat.main.cdc_storage_tbl SET name = 'a1' WHERE id = 1")
    conn.execute("UPDATE test_cat.main.cdc_storage_tbl SET name = 'a2' WHERE id = 1")
    conn.execute("COMMIT")

    pairs = storage_table.table_changes(start.snapshot_id + 1).updates()

    assert _names(pairs) == [("a0", "a2")]


def test_changeset_updates_insert_update_delete_in_range(storage_table: Table) -> None:
    start = storage_table.current_snapshot()
    assert start is not None
    storage_table.append(_make_arrow_table([1, 2], ["a0", "b0"]))
    storage_table.upsert(_make_arrow_table([1], ["a1"]), join_cols=["id"])
    storage_table.upsert(_make_arrow_table([1], ["a2"]), join_cols=["id"])
    storage_table.delete("id = 1")

    result = storage_table.table_changes(start.snapshot_id + 1)

    assert _names(result.updates()) == [("a0", "a1"), ("a1", "a2")]
    assert result.deletes().column("name").to_pylist() == ["a2"]


def test_changeset_updates_readme_status_filter_drops_split_pairs(storage_table: Table) -> None:
    """The README example: a filter on a column the update changes keeps one image of each pair."""
    storage_table.append(_make_arrow_table([1, 2], ["active", "inactive"]))
    start = storage_table.current_snapshot()
    assert start is not None
    storage_table.upsert(_make_arrow_table([1, 2], ["inactive", "active"]), join_cols=["id"])

    result = storage_table.table_changes(start.snapshot_id + 1, filter_expr="name = 'active'")

    assert result.summary() == {"update_preimage": 1, "update_postimage": 1}
    assert result.updates() == []
    assert result.update_preimages().column("id").to_pylist() == [1]
    assert result.update_postimages().column("id").to_pylist() == [2]


def test_changeset_updates_partial_filter_returns_only_complete_pairs(storage_table: Table) -> None:
    storage_table.append(_make_arrow_table([1], ["v0"]))
    start = storage_table.current_snapshot()
    assert start is not None
    for k in range(1, 4):
        storage_table.upsert(_make_arrow_table([1], [f"v{k}"]), join_cols=["id"])

    # Drops the pre-image of v0 -> v1; the later two updates keep both images.
    result = storage_table.table_changes(start.snapshot_id + 1, filter_expr="name <> 'v0'")

    assert _names(result.updates()) == [("v1", "v2"), ("v2", "v3")]


def test_changeset_updates_filter_on_unchanged_key_keeps_all_pairs(storage_table: Table) -> None:
    storage_table.append(_make_arrow_table([1, 2], ["a0", "b0"]))
    start = storage_table.current_snapshot()
    assert start is not None
    storage_table.upsert(_make_arrow_table([1, 2], ["a1", "b1"]), join_cols=["id"])
    storage_table.upsert(_make_arrow_table([1], ["a2"]), join_cols=["id"])

    result = storage_table.table_changes(start.snapshot_id + 1, filter_expr="id = 1")

    assert _names(result.updates()) == [("a0", "a1"), ("a1", "a2")]


def _changeset(rows: list[dict[str, object]]) -> ChangeSet:
    return ChangeSet(
        pa.Table.from_pylist(
            rows,
            schema=pa.schema(
                [
                    ("snapshot_id", pa.int64()),
                    ("rowid", pa.int64()),
                    ("change_type", pa.string()),
                    ("name", pa.string()),
                ]
            ),
        )
    )


def test_changeset_updates_drops_unpaired_images() -> None:
    changeset = _changeset(
        [
            {"snapshot_id": 3, "rowid": 0, "change_type": "update_preimage", "name": "a"},
            {"snapshot_id": 3, "rowid": 0, "change_type": "update_postimage", "name": "b"},
            {"snapshot_id": 4, "rowid": 0, "change_type": "update_preimage", "name": "b"},
            {"snapshot_id": 4, "rowid": 1, "change_type": "update_postimage", "name": "z"},
        ]
    )
    assert _names(changeset.updates()) == [("a", "b")]


def test_changeset_updates_ambiguous_images_raise() -> None:
    """Two pre/post pairs for one row in one snapshot cannot be paired reliably."""
    changeset = _changeset(
        [
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_preimage", "name": "b1"},
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_preimage", "name": "b2"},
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_postimage", "name": "b2"},
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_postimage", "name": "b2"},
        ]
    )
    with pytest.raises(ValueError) as excinfo:
        changeset.updates()
    message = str(excinfo.value)
    assert "more than one update image for one row in one snapshot" in message
    assert "snapshot_id=5, rowid=1" in message
    assert "update_preimages()" not in message


def test_changeset_updates_ambiguous_with_single_postimage_raises() -> None:
    changeset = _changeset(
        [
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_preimage", "name": "b0"},
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_preimage", "name": "b1"},
            {"snapshot_id": 5, "rowid": 1, "change_type": "update_postimage", "name": "b1"},
        ]
    )
    with pytest.raises(ValueError, match="more than one update image"):
        changeset.updates()


@pytest.mark.parametrize("maintenance", ["flush_inlined_data", "checkpoint"])
def test_changeset_updates_after_inlined_flush_raises(catalog: Catalog, maintenance: str) -> None:
    """Pins upstream behaviour: flushing inlined data duplicates the images of an earlier update.

    Two updates of an inlined row, then a flush: a range that ends before the
    flush reports two pre- and two post-images in the first update's snapshot
    and the second update as an insert. If DuckLake stops doing that, the pairs
    must be exact.
    """
    table = catalog.create_table(
        "cdc_flush_tbl",
        Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType()),
        ),
    )
    table.append(_make_arrow_table([0, 1], ["a0", "b0"]))
    start = table.current_snapshot()
    assert start is not None
    table.upsert(_make_arrow_table([1], ["b1"]), join_cols=["id"])
    first_update = table.current_snapshot()
    assert first_update is not None
    table.upsert(_make_arrow_table([1], ["b2"]), join_cols=["id"])
    end = table.current_snapshot()
    assert end is not None
    if maintenance == "checkpoint":
        table.maintenance().checkpoint()
    else:
        catalog.connection.execute("CALL ducklake_flush_inlined_data('test_cat')")

    result = table.table_changes(start.snapshot_id + 1, end.snapshot_id)
    try:
        pairs = result.updates()
    except ValueError as exc:
        message = str(exc)
        assert f"snapshot_id={first_update.snapshot_id}, rowid=" in message
        assert "flushed" in message
        assert "Narrow the range" in message
        assert "to_arrow()" in message
    else:
        assert _names(pairs) == [("b0", "b1"), ("b1", "b2")]


@pytest.mark.parametrize("missing", ["snapshot_id", "rowid"])
def test_changeset_updates_without_metadata_columns_raises(missing: str) -> None:
    changeset = _changeset(
        [
            {"snapshot_id": 3, "rowid": 0, "change_type": "update_preimage", "name": "a"},
            {"snapshot_id": 3, "rowid": 0, "change_type": "update_postimage", "name": "b"},
        ]
    )
    stripped = ChangeSet(changeset.to_arrow().drop_columns([missing]))
    with pytest.raises(ValueError, match=f"requires the '{missing}' column"):
        stripped.updates()


def test_changeset_updates_row_updated_across_compaction_raises(catalog: Catalog) -> None:
    """Pins upstream behaviour: merge_adjacent_files followed by another update duplicates images.

    DuckLake reports the post-compaction update as a second pre/post image in
    the earlier update's snapshot plus an insert. updates() raises on the
    duplicates; tolerating exact pairs only covers DuckLake fixing this.
    """
    catalog.set_option("data_inlining_row_limit", "0")
    table = catalog.create_table(
        "cdc_compact_tbl",
        Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType()),
        ),
    )
    table.append(_make_arrow_table([0, 1, 2], ["a", "b0", "c"]))
    table.append(_make_arrow_table([3, 4], ["d", "e"]))
    start = table.current_snapshot()
    assert start is not None
    table.upsert(_make_arrow_table([1], ["b1"]), join_cols=["id"])
    table.upsert(_make_arrow_table([1], ["b2"]), join_cols=["id"])
    table.maintenance().compact()
    table.upsert(_make_arrow_table([1], ["b3"]), join_cols=["id"])

    result = table.table_changes(start.snapshot_id + 1)
    try:
        pairs = result.updates()
    except ValueError as exc:
        assert "more than one update image for one row in one snapshot" in str(exc)
    else:
        assert _names(pairs) == [("b0", "b1"), ("b1", "b2"), ("b2", "b3")]


def test_changeset_updates_after_compaction_misreported_upstream(catalog: Catalog) -> None:
    """Pins upstream behaviour: a documented updates() limitation, not a guarantee.

    After merge_adjacent_files, DuckLake reports the pre-compaction upsert of
    id 2 as a delete plus a pair whose two images are identical, the upsert's
    insert of id 3 as such a pair too, and the post-compaction updates of both
    as inserts. Each key holds one pre- and one post-image, so updates() cannot
    detect it. Accepts the correct history too, so a DuckLake fix does not fail it.
    """
    catalog.set_option("data_inlining_row_limit", "0")
    table = catalog.create_table(
        "cdc_compact_misreport_tbl",
        Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType()),
        ),
    )
    start = table.current_snapshot()
    assert start is not None
    table.append(_make_arrow_table([0, 1, 2], ["a0", "b0", "c0"]))
    table.append(_make_arrow_table([5], ["f0"]))
    table.upsert(_make_arrow_table([2, 3], ["c1", "d0"]), join_cols=["id"])
    table.maintenance().compact()
    table.upsert(_make_arrow_table([2, 3], ["c2", "d1"]), join_cols=["id"])

    pairs = table.table_changes(start.snapshot_id + 1).updates()

    upstream_misreport = [("c1", "c1"), ("d0", "d0")]
    correct = [("c0", "c1"), ("c1", "c2"), ("d0", "d1")]
    assert _names(pairs) in (upstream_misreport, correct)


def test_changeset_updates_on_insertions_raises(table: Table) -> None:
    table.append(_make_arrow_table([1], ["alice"]))
    with pytest.raises(ValueError, match="no change_type column"):
        table.table_insertions(0).updates()


def test_changeset_updates_with_column_projection(storage_table: Table) -> None:
    storage_table.append(_make_arrow_table([1], ["v0"]))
    start = storage_table.current_snapshot()
    assert start is not None
    storage_table.upsert(_make_arrow_table([1], ["v1"]), join_cols=["id"])
    storage_table.upsert(_make_arrow_table([1], ["v2"]), join_cols=["id"])

    pairs = storage_table.table_changes(start.snapshot_id + 1, columns=["name"]).updates()

    assert _names(pairs) == [("v0", "v1"), ("v1", "v2")]


def test_changeset_has_updates_true(table: Table) -> None:
    table.append(_make_arrow_table([1], ["alice"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.upsert(_make_arrow_table([1], ["alice_v2"]), join_cols=["id"])
    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(snap_after_insert.snapshot_id, snap_after.snapshot_id)
    assert result.has_updates() is True


def test_changeset_has_updates_false(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))

    result = table.table_changes(start)
    assert result.has_updates() is False


# ---------------------------------------------------------------------------
# 27-30: ChangeSet on insertions/deletions (no change_type col)
# ---------------------------------------------------------------------------


def test_insertions_changeset_inserts_raises(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))

    result = table.table_insertions(start)
    with pytest.raises(ValueError, match="no change_type column"):
        result.inserts()


def test_changeset_num_rows(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1, 2, 3], ["a", "b", "c"]))

    result = table.table_insertions(start)
    assert result.num_rows == 3


def test_changeset_column_names(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))

    # table_insertions returns only data columns (no metadata cols)
    result = table.table_insertions(start)
    cols = result.column_names
    assert "id" in cols
    assert "name" in cols

    # table_changes returns metadata cols + data cols
    result2 = table.table_changes(start)
    cols2 = result2.column_names
    assert "snapshot_id" in cols2
    assert "rowid" in cols2
    assert "change_type" in cols2
    assert "id" in cols2
    assert "name" in cols2


def test_changeset_to_pandas(table: Table) -> None:
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))

    result = table.table_insertions(start)
    df = result.to_pandas()
    import pandas as pd  # type: ignore[import-untyped]

    assert isinstance(df, pd.DataFrame)
    assert len(df) == 2


# ---------------------------------------------------------------------------
# 31-35: Edge cases
# ---------------------------------------------------------------------------


def test_cdc_empty_range(table: Table) -> None:
    """Deletions between two insert-only snapshots returns empty."""
    table.append(_make_arrow_table([1], ["alice"]))
    snap_after_first = table.current_snapshot()
    assert snap_after_first is not None

    table.append(_make_arrow_table([2], ["bob"]))
    snap_after_second = table.current_snapshot()
    assert snap_after_second is not None

    result = table.table_deletions(snap_after_first.snapshot_id, snap_after_second.snapshot_id)
    assert result.num_rows == 0


def test_cdc_across_many_snapshots(table: Table) -> None:
    """5+ snapshots; CDC range spans all."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    for i in range(6):
        table.append(_make_arrow_table([i * 10 + j for j in range(3)], [f"n{i}_{j}" for j in range(3)]))

    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_insertions(start, snap_after.snapshot_id)
    assert result.num_rows == 18  # 6 * 3


def test_cdc_with_null_values(table: Table) -> None:
    """Insert rows with NULLs, delete them; CDC captures NULLs."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    table.append(_make_arrow_table([1, 2], [None, "bob"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    inserts = table.table_insertions(start, snap_after_insert.snapshot_id)
    names = inserts.to_arrow().column("name").to_pylist()
    assert None in names

    table.delete("id = 1")
    deletions = table.table_deletions(snap_after_insert.snapshot_id)
    del_names = deletions.to_arrow().column("name").to_pylist()
    assert None in del_names


def test_cdc_after_upsert(table: Table) -> None:
    """Upsert produces update pre/post images in changes."""
    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    snap_after_insert = table.current_snapshot()
    assert snap_after_insert is not None

    table.upsert(_make_arrow_table([1, 3], ["alice_v2", "carol"]), join_cols=["id"])
    snap_after_upsert = table.current_snapshot()
    assert snap_after_upsert is not None

    result = table.table_changes(snap_after_insert.snapshot_id, snap_after_upsert.snapshot_id)
    assert result.num_rows >= 1
    change_types = set(result.to_arrow().column("change_type").to_pylist())
    assert "insert" in change_types


def test_table_changes_end_time_none(table: Table) -> None:
    """Call table_changes(start_time=ts) without end_time; defaults to current."""
    snap_start = table.current_snapshot()
    assert snap_start is not None
    start_time = snap_start.timestamp

    table.append(_make_arrow_table([1, 2], ["alice", "bob"]))
    table.delete("id = 1")

    result = table.table_changes(start_time=start_time)
    assert sorted(result.inserts().column("id").to_pylist()) == [1, 2]
    assert result.deletes().column("id").to_pylist() == [1]


def test_table_changes_end_snapshot_only_raises(table: Table) -> None:
    """Calling table_changes(end_snapshot=5) without start raises ValueError."""
    with pytest.raises(ValueError, match="start_snapshot is required"):
        table.table_changes(end_snapshot=5)


def test_cdc_on_empty_table(table: Table) -> None:
    """CDC query on table with no data returns empty ChangeSet."""
    snap = table.current_snapshot()
    start = snap.snapshot_id if snap else 0
    result = table.table_changes(start)
    assert result.num_rows == 0


def test_cdc_single_row_lifecycle(table: Table) -> None:
    """Insert, update, delete same row across snapshots."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0

    # Insert
    table.append(_make_arrow_table([42], ["the_answer"]))

    # Update
    table.upsert(_make_arrow_table([42], ["the_answer_v2"]), join_cols=["id"])

    # Delete
    table.delete("id = 42")

    snap_after = table.current_snapshot()
    assert snap_after is not None

    result = table.table_changes(start, snap_after.snapshot_id)
    change_types = set(result.to_arrow().column("change_type").to_pylist())
    assert "insert" in change_types
    assert "delete" in change_types


# ---------------------------------------------------------------------------
# SQL injection: catalog name with special chars in CDC
# ---------------------------------------------------------------------------


def test_cdc_catalog_name_with_special_chars(tmp_path: Path) -> None:
    """Catalog name with quotes doesn't break CDC queries."""
    meta_db = str(tmp_path / "meta.duckdb")
    data_dir = str(tmp_path / "data")
    os.makedirs(data_dir, exist_ok=True)
    cat = Catalog("cat'quote", meta_db, data_path=data_dir)
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
    )
    tbl = cat.create_table("cdc_special", schema)

    snap_before = tbl.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    tbl.append(_make_arrow_table([1], ["alice"]))

    result = tbl.table_insertions(start)
    assert result.num_rows == 1


def test_table_changes_end_time_only_raises(table: Table) -> None:
    """Calling table_changes(end_time=ts) without start_time raises ValueError."""
    with pytest.raises(ValueError, match="start_time is required"):
        table.table_changes(end_time=datetime.now(tz=UTC))


def test_changeset_summary_on_insertions_raises(table: Table) -> None:
    """summary() on a ChangeSet from table_insertions() raises ValueError."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    with pytest.raises(ValueError, match="no change_type column"):
        result.summary()


def test_changeset_has_updates_on_insertions_raises(table: Table) -> None:
    """has_updates() on a ChangeSet from table_insertions() raises ValueError."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    with pytest.raises(ValueError, match="no change_type column"):
        result.has_updates()


def test_changeset_deletes_on_insertions_raises(table: Table) -> None:
    """deletes() on a ChangeSet from table_insertions() raises ValueError."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    with pytest.raises(ValueError, match="no change_type column"):
        result.deletes()


def test_changeset_to_pandas_not_installed(table: Table) -> None:
    """to_pandas() raises ImportError when pandas is not importable."""
    from unittest.mock import patch

    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)

    with patch("pyducklake.cdc.importlib.util.find_spec", return_value=None):
        with pytest.raises(ImportError, match="pandas is required"):
            result.to_pandas()


def test_changeset_repr(table: Table) -> None:
    """repr(ChangeSet) contains expected info."""
    snap_before = table.current_snapshot()
    start = snap_before.snapshot_id if snap_before else 0
    table.append(_make_arrow_table([1], ["alice"]))
    result = table.table_insertions(start)
    r = repr(result)
    assert "ChangeSet" in r
    assert "num_rows=1" in r
