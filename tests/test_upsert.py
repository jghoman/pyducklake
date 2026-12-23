"""Tests for Table.upsert()."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

from pyducklake import Catalog, NoSuchTableError, Schema, Table, UpsertResult
from pyducklake.expressions import GreaterThan
from pyducklake.types import (
    DoubleType,
    DucklakeType,
    IntegerType,
    NestedField,
    StringType,
    StructType,
    TimestampTZType,
    UUIDType,
)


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
    return catalog.create_table("upsert_tbl", schema)


def _make_arrow_table(ids: list[int], names: list[str], values: list[int]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "name": pa.array(names, type=pa.string()),
            "value": pa.array(values, type=pa.int32()),
        }
    )


def test_upsert_insert_only(table: Table) -> None:
    df = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    result = table.upsert(df, join_cols=("id",))

    assert isinstance(result, UpsertResult)
    assert result.rows_inserted == 2
    assert result.rows_updated == 0

    data = table.scan().to_arrow()
    assert data.num_rows == 2


def test_upsert_update_only(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)

    df2 = _make_arrow_table([1, 2], ["alice_updated", "bob_updated"], [100, 200])
    result = table.upsert(df2, join_cols=("id",))

    assert result.rows_updated == 2
    assert result.rows_inserted == 0

    data = table.scan().to_arrow()
    assert data.num_rows == 2
    names = sorted(data.column("name").to_pylist())
    assert names == ["alice_updated", "bob_updated"]


def test_upsert_mixed(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)

    # id=2 matches (update), id=3 is new (insert)
    df2 = _make_arrow_table([2, 3], ["bob_updated", "carol"], [200, 30])
    result = table.upsert(df2, join_cols=("id",))

    assert result.rows_updated == 1
    assert result.rows_inserted == 1

    data = table.scan().to_arrow()
    assert data.num_rows == 3
    ids = sorted(data.column("id").to_pylist())
    assert ids == [1, 2, 3]


def test_upsert_multiple_join_cols(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="a", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="b", field_type=IntegerType(), required=True),
        NestedField(field_id=3, name="val", field_type=StringType()),
    )
    table = catalog.create_table("upsert_multi", schema)

    df1 = pa.table(
        {
            "a": pa.array([1, 1, 2], type=pa.int32()),
            "b": pa.array([10, 20, 10], type=pa.int32()),
            "val": pa.array(["x", "y", "z"], type=pa.string()),
        }
    )
    table.append(df1)

    # (1,10) matches, (2,20) is new
    df2 = pa.table(
        {
            "a": pa.array([1, 2], type=pa.int32()),
            "b": pa.array([10, 20], type=pa.int32()),
            "val": pa.array(["x_updated", "w"], type=pa.string()),
        }
    )
    result = table.upsert(df2, join_cols=("a", "b"))

    assert result.rows_updated == 1
    assert result.rows_inserted == 1

    data = table.scan().to_arrow()
    assert data.num_rows == 4


def test_upsert_preserves_unmatched(table: Table) -> None:
    df1 = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df1)

    # Only upsert id=2
    df2 = _make_arrow_table([2], ["bob_updated"], [200])
    table.upsert(df2, join_cols=("id",))

    data = table.scan().to_arrow()
    assert data.num_rows == 3
    # alice and carol should be unchanged
    id_to_name = dict(zip(data.column("id").to_pylist(), data.column("name").to_pylist()))
    assert id_to_name[1] == "alice"
    assert id_to_name[3] == "carol"
    assert id_to_name[2] == "bob_updated"


# ---------------------------------------------------------------------------
# Additional upsert tests
# ---------------------------------------------------------------------------


def test_upsert_all_rows_match_zero_inserted(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    df2 = _make_arrow_table([1, 2], ["alice_v2", "bob_v2"], [100, 200])
    result = table.upsert(df2, join_cols=("id",))
    assert result.rows_inserted == 0
    assert result.rows_updated == 2


def test_upsert_with_null_in_non_join_col(table: Table) -> None:
    df1 = _make_arrow_table([1], ["alice"], [10])
    table.append(df1)
    # Update name to NULL
    df2 = pa.table(
        {
            "id": pa.array([1], type=pa.int32()),
            "name": pa.array([None], type=pa.string()),
            "value": pa.array([99], type=pa.int32()),
        }
    )
    result = table.upsert(df2, join_cols=("id",))
    assert result.rows_updated == 1
    assert result.rows_inserted == 0
    data = table.scan().to_arrow()
    assert data.column("name").to_pylist() == [None]
    assert data.column("value").to_pylist() == [99]


def test_upsert_result_fields(table: Table) -> None:
    df = _make_arrow_table([1], ["alice"], [10])
    result = table.upsert(df, join_cols=("id",))
    assert hasattr(result, "rows_updated")
    assert hasattr(result, "rows_inserted")
    assert isinstance(result.rows_updated, int)
    assert isinstance(result.rows_inserted, int)


def test_upsert_creates_snapshot(table: Table) -> None:
    df1 = _make_arrow_table([1], ["alice"], [10])
    table.append(df1)
    snapshots_before = len(table.snapshots())
    df2 = _make_arrow_table([1], ["alice_v2"], [100])
    table.upsert(df2, join_cols=("id",))
    snapshots_after = len(table.snapshots())
    assert snapshots_after > snapshots_before


def test_upsert_join_cols_as_list(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    df2 = _make_arrow_table([2, 3], ["bob_v2", "carol"], [200, 30])
    result = table.upsert(df2, join_cols=["id"])
    assert result.rows_updated == 1
    assert result.rows_inserted == 1
    data = table.scan().to_arrow()
    assert data.num_rows == 3


def test_upsert_single_join_col_single_row(table: Table) -> None:
    df1 = _make_arrow_table([1], ["alice"], [10])
    table.append(df1)
    df2 = _make_arrow_table([1], ["alice_updated"], [100])
    result = table.upsert(df2, join_cols=("id",))
    assert result.rows_updated == 1
    assert result.rows_inserted == 0
    data = table.scan().to_arrow()
    assert data.num_rows == 1
    assert data.column("name").to_pylist() == ["alice_updated"]


def test_upsert_preserves_unmatched_values(table: Table) -> None:
    df1 = _make_arrow_table([1, 2, 3], ["alice", "bob", "carol"], [10, 20, 30])
    table.append(df1)
    df2 = _make_arrow_table([2], ["bob_v2"], [200])
    table.upsert(df2, join_cols=("id",))
    data = table.scan().to_arrow()
    id_to_name = dict(zip(data.column("id").to_pylist(), data.column("name").to_pylist()))
    id_to_value = dict(zip(data.column("id").to_pylist(), data.column("value").to_pylist()))
    assert id_to_name[1] == "alice"
    assert id_to_value[1] == 10
    assert id_to_name[3] == "carol"
    assert id_to_value[3] == 30
    assert id_to_name[2] == "bob_v2"
    assert id_to_value[2] == 200


def test_upsert_then_time_travel(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    snap_before = table.current_snapshot()
    assert snap_before is not None
    df2 = _make_arrow_table([1], ["alice_v2"], [100])
    table.upsert(df2, join_cols=("id",))
    # Time-travel to pre-upsert snapshot
    old_data = table.scan(snapshot_id=snap_before.snapshot_id).to_arrow()
    assert old_data.num_rows == 2
    old_names = dict(zip(old_data.column("id").to_pylist(), old_data.column("name").to_pylist()))
    assert old_names[1] == "alice"


def test_upsert_then_delete(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    df2 = _make_arrow_table([2, 3], ["bob_v2", "carol"], [200, 30])
    table.upsert(df2, join_cols=("id",))
    table.delete(GreaterThan("value", 100))
    data = table.scan().to_arrow()
    assert sorted(data.column("id").to_pylist()) == [1, 3]


def test_upsert_updates_only_non_join_cols(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    df2 = _make_arrow_table([1, 2], ["alice_v2", "bob_v2"], [100, 200])
    table.upsert(df2, join_cols=("id",))
    data = table.scan().to_arrow()
    # Join column "id" should be unchanged
    assert sorted(data.column("id").to_pylist()) == [1, 2]
    # Non-join columns should be updated
    id_to_name = dict(zip(data.column("id").to_pylist(), data.column("name").to_pylist()))
    assert id_to_name[1] == "alice_v2"
    assert id_to_name[2] == "bob_v2"


def test_upsert_with_different_column_order(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    # Source table with columns in different order: value, name, id
    df2 = pa.table(
        {
            "value": pa.array([100], type=pa.int32()),
            "name": pa.array(["alice_v2"], type=pa.string()),
            "id": pa.array([1], type=pa.int32()),
        }
    )
    result = table.upsert(df2, join_cols=("id",))
    assert result.rows_updated == 1
    data = table.scan().to_arrow()
    id_to_name = dict(zip(data.column("id").to_pylist(), data.column("name").to_pylist()))
    assert id_to_name[1] == "alice_v2"


# ---------------------------------------------------------------------------
# Join key semantics and result counts (#120)
# ---------------------------------------------------------------------------


@pytest.fixture()
def nullable_key_table(catalog: Catalog) -> Table:
    schema = Schema(
        NestedField(field_id=1, name="a", field_type=IntegerType()),
        NestedField(field_id=2, name="b", field_type=StringType()),
        NestedField(field_id=3, name="v", field_type=StringType()),
    )
    return catalog.create_table("upsert_nullable_key", schema)


def _sorted_rows(table: Table) -> list[dict[str, object]]:
    return sorted(table.scan().to_arrow().to_pylist(), key=repr)


def test_upsert_duplicate_key_matching_target_raises(table: Table) -> None:
    table.append(_make_arrow_table([1], ["alice"], [10]))
    before = _sorted_rows(table)
    snapshots = len(table.snapshots())
    src = _make_arrow_table([1, 1], ["a1", "a2"], [11, 12])
    with pytest.raises(ValueError, match=r"duplicate join key.*\(1\)"):
        table.upsert(src, join_cols=["id"])
    assert _sorted_rows(table) == before
    assert len(table.snapshots()) == snapshots


def test_upsert_duplicate_key_not_in_target_raises(table: Table) -> None:
    table.append(_make_arrow_table([2], ["bob"], [20]))
    before = _sorted_rows(table)
    src = _make_arrow_table([1, 3, 1], ["a1", "c", "a2"], [11, 30, 12])
    with pytest.raises(ValueError, match="duplicate join key"):
        table.upsert(src, join_cols=["id"])
    assert _sorted_rows(table) == before


def test_upsert_duplicate_composite_key_raises(nullable_key_table: Table) -> None:
    src = pa.table({"a": pa.array([1, 1], type=pa.int32()), "b": ["x", "x"], "v": ["v1", "v2"]})
    with pytest.raises(ValueError, match=r"duplicate join key.*\(1, 'x'\)"):
        nullable_key_table.upsert(src, join_cols=["a", "b"])
    assert nullable_key_table.scan().count() == 0


def test_upsert_composite_key_sharing_one_column_is_not_duplicate(nullable_key_table: Table) -> None:
    src = pa.table({"a": pa.array([1, 1], type=pa.int32()), "b": ["x", "y"], "v": ["v1", "v2"]})
    result = nullable_key_table.upsert(src, join_cols=["a", "b"])
    assert result == UpsertResult(rows_updated=0, rows_inserted=2)


def test_upsert_duplicate_key_spelled_in_other_case_raises(table: Table) -> None:
    """Duplicate detection uses the resolved join column, whatever case join_cols uses."""
    src = _make_arrow_table([1, 1], ["a1", "a2"], [11, 12])
    with pytest.raises(ValueError, match="duplicate join key"):
        table.upsert(src, join_cols=["ID"])


def test_upsert_key_checks_accept_polars_string_view_source(nullable_key_table: Table) -> None:
    """Polars exports strings as string_view; pyarrow cannot filter those, so key checks must not push filters."""
    import polars as pl

    nullable_key_table.append(pa.table({"a": pa.array([1], type=pa.int32()), "b": ["x"], "v": ["old"]}))
    src = pl.DataFrame(
        {"a": [1, 2], "b": ["x", "y"], "v": ["new", "w"]}, schema={"a": pl.Int32, "b": pl.String, "v": pl.String}
    )
    assert nullable_key_table.upsert(src, join_cols=["b"]) == UpsertResult(rows_updated=1, rows_inserted=1)
    dup = pl.DataFrame(
        {"a": [3, 4], "b": ["z", "z"], "v": ["p", "q"]}, schema={"a": pl.Int32, "b": pl.String, "v": pl.String}
    )
    with pytest.raises(ValueError, match=r"duplicate join key.*\('z'\)"):
        nullable_key_table.upsert(dup, join_cols=["b"])


@pytest.mark.parametrize(
    ("values", "duplicate"),
    [
        ([float("nan"), float("nan")], True),
        ([-0.0, 0.0], True),
        ([1.0, 2.0], False),
    ],
)
def test_upsert_float_key_duplicates_follow_sql_equality(
    catalog: Catalog, values: list[float], duplicate: bool
) -> None:
    """DuckDB's = treats NaN as equal to NaN and -0.0 as equal to 0.0; duplicate detection agrees."""
    schema = Schema(
        NestedField(field_id=1, name="k", field_type=DoubleType()),
        NestedField(field_id=2, name="v", field_type=StringType()),
    )
    tbl = catalog.create_table("upsert_float_key", schema)
    src = pa.table({"k": pa.array(values, type=pa.float64()), "v": ["a", "b"]})
    if duplicate:
        with pytest.raises(ValueError, match="duplicate join key"):
            tbl.upsert(src, join_cols=["k"])
    else:
        assert tbl.upsert(src, join_cols=["k"]) == UpsertResult(rows_updated=0, rows_inserted=2)


_UUID = "6f1c2a3e-0000-4000-8000-00000000000a"


def _key_table(catalog: Catalog, key_type: DucklakeType) -> Table:
    schema = Schema(
        NestedField(field_id=1, name="k", field_type=key_type),
        NestedField(field_id=2, name="v", field_type=StringType()),
    )
    return catalog.create_table("upsert_typed_key", schema)


@pytest.mark.parametrize(
    ("key_type", "seed_key", "source_keys"),
    [
        pytest.param(UUIDType(), _UUID, pa.array([_UUID, _UUID.upper()]), id="uuid-strings-differing-in-case"),
        pytest.param(IntegerType(), 1, pa.array(["1", "01"]), id="int-from-zero-padded-strings"),
        pytest.param(
            TimestampTZType(),
            None,
            pa.array(["2024-01-01 12:00:00+00", "2024-01-01 14:00:00+02"]),
            id="timestamptz-same-instant-two-offsets",
        ),
        pytest.param(IntegerType(), None, pa.array([1.2, 1.4]), id="int-from-doubles-rounding-alike"),
    ],
)
def test_upsert_keys_equal_after_cast_to_table_type_are_duplicates(
    catalog: Catalog, key_type: DucklakeType, seed_key: object, source_keys: pa.Array
) -> None:
    """Keys are compared as the table's type, as the MERGE compares them, not as the source's type."""
    tbl = _key_table(catalog, key_type)
    if seed_key is not None:
        catalog.connection.execute(f"INSERT INTO {tbl.fully_qualified_name} VALUES (?, 'seed')", [seed_key])
    before_rows = tbl.scan().count()
    before_snapshots = len(tbl.snapshots())
    src = pa.table({"k": source_keys, "v": ["a", "b"]})
    with pytest.raises(ValueError, match="duplicate join key"):
        tbl.upsert(src, join_cols=["k"])
    assert tbl.scan().count() == before_rows
    assert len(tbl.snapshots()) == before_snapshots


def test_upsert_uuid_string_in_other_case_matches_existing_row(catalog: Catalog) -> None:
    tbl = _key_table(catalog, UUIDType())
    catalog.connection.execute(f"INSERT INTO {tbl.fully_qualified_name} VALUES (?, 'old')", [_UUID])
    other = "6f1c2a3e-0000-4000-8000-00000000000b"
    src = pa.table({"k": [_UUID.upper(), other.upper()], "v": ["new", "other"]})
    assert tbl.upsert(src, join_cols=["k"]) == UpsertResult(rows_updated=1, rows_inserted=1)
    rows = catalog.connection.execute(f"SELECT k::VARCHAR, v FROM {tbl.fully_qualified_name} ORDER BY 1").fetchall()
    assert rows == [(_UUID, "new"), (other, "other")]


def test_upsert_uncastable_key_writes_nothing(catalog: Catalog) -> None:
    tbl = _key_table(catalog, IntegerType())
    tbl.append(pa.table({"k": pa.array([1], type=pa.int32()), "v": ["seed"]}))
    before = len(tbl.snapshots())
    src = pa.table({"k": ["2", "abc"], "v": ["a", "b"]})
    with pytest.raises(duckdb.ConversionException, match="abc"):
        tbl.upsert(src, join_cols=["k"])
    assert len(tbl.snapshots()) == before
    assert tbl.scan().count() == 1


def test_upsert_null_join_key_raises(nullable_key_table: Table) -> None:
    src = pa.table({"a": pa.array([1, None], type=pa.int32()), "b": ["x", "y"], "v": ["v1", "v2"]})
    with pytest.raises(ValueError, match=r"NULL in join column.*'a'"):
        nullable_key_table.upsert(src, join_cols=["a", "b"])
    assert nullable_key_table.scan().count() == 0


def test_upsert_pandas_nan_key_arrives_as_null_and_raises(catalog: Catalog) -> None:
    import pandas as pd

    tbl = _key_table(catalog, DoubleType())
    src = pd.DataFrame({"k": [1.0, float("nan")], "v": ["a", "b"]})
    with pytest.raises(ValueError, match="NULL in join column"):
        tbl.upsert(src, join_cols=["k"])
    assert tbl.scan().count() == 0


def test_upsert_null_in_second_join_column_raises(nullable_key_table: Table) -> None:
    src = pa.table({"a": pa.array([1], type=pa.int32()), "b": pa.array([None], type=pa.string()), "v": ["v1"]})
    with pytest.raises(ValueError, match=r"NULL in join column.*'b'"):
        nullable_key_table.upsert(src, join_cols=["a", "b"])


def test_upsert_repeated_null_key_does_not_accumulate_rows(nullable_key_table: Table) -> None:
    """Before #120 every upsert of a NULL-key row inserted another copy."""
    src = pa.table({"a": pa.array([None], type=pa.int32()), "b": ["x"], "v": ["v1"]})
    for _ in range(2):
        with pytest.raises(ValueError, match="NULL in join column"):
            nullable_key_table.upsert(src, join_cols=["a"])
    assert nullable_key_table.scan().count() == 0


def test_upsert_null_in_non_join_column_of_nullable_table_is_allowed(nullable_key_table: Table) -> None:
    src = pa.table({"a": pa.array([1], type=pa.int32()), "b": pa.array([None], type=pa.string()), "v": ["v1"]})
    result = nullable_key_table.upsert(src, join_cols=["a"])
    assert result == UpsertResult(rows_updated=0, rows_inserted=1)


def test_upsert_counts_every_target_row_a_key_matches(table: Table) -> None:
    """A key that matches two target rows updates both; rows_updated counts target rows."""
    table.append(_make_arrow_table([1, 1, 2], ["a", "b", "c"], [1, 2, 3]))
    result = table.upsert(_make_arrow_table([1, 3], ["new", "d"], [10, 30]), join_cols=["id"])
    assert result == UpsertResult(rows_updated=2, rows_inserted=1)
    assert _sorted_rows(table) == sorted(
        [
            {"id": 1, "name": "new", "value": 10},
            {"id": 1, "name": "new", "value": 10},
            {"id": 2, "name": "c", "value": 3},
            {"id": 3, "name": "d", "value": 30},
        ],
        key=repr,
    )


def test_upsert_all_columns_are_join_cols_reports_no_updates(nullable_key_table: Table) -> None:
    """With nothing to SET, matched target rows are left untouched and not counted."""
    nullable_key_table.append(pa.table({"a": pa.array([1], type=pa.int32()), "b": ["x"], "v": ["v"]}))
    src = pa.table({"a": pa.array([1, 2], type=pa.int32()), "b": ["x", "y"], "v": ["v", "w"]})
    result = nullable_key_table.upsert(src, join_cols=["a", "b", "v"])
    assert result == UpsertResult(rows_updated=0, rows_inserted=1)
    assert nullable_key_table.scan().count() == 2


def test_upsert_creates_exactly_one_snapshot(table: Table) -> None:
    """The key checks and the insert count are reads and must not commit snapshots of their own."""
    table.append(_make_arrow_table([1], ["alice"], [10]))
    before = len(table.snapshots())
    result = table.upsert(_make_arrow_table([1, 2], ["a2", "bob"], [11, 20]), join_cols=["id"])
    assert result == UpsertResult(rows_updated=1, rows_inserted=1)
    assert len(table.snapshots()) == before + 1


@pytest.mark.parametrize(
    "ids",
    [pytest.param([1, 1], id="duplicate-key"), pytest.param([None], id="null-key")],
)
def test_rejected_upsert_creates_no_snapshot(nullable_key_table: Table, ids: list[int | None]) -> None:
    before = len(nullable_key_table.snapshots())
    src = pa.table({"a": pa.array(ids, type=pa.int32()), "b": ["x"] * len(ids), "v": ["v"] * len(ids)})
    with pytest.raises(ValueError):
        nullable_key_table.upsert(src, join_cols=["a"])
    assert len(nullable_key_table.snapshots()) == before


def test_failed_merge_writes_nothing(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType(), required=True),
    )
    tbl = catalog.create_table("upsert_required", schema)
    before = len(tbl.snapshots())
    src = pa.table({"id": pa.array([1], type=pa.int32()), "name": pa.array([None], type=pa.string())})
    with pytest.raises(duckdb.Error, match="NOT NULL"):
        tbl.upsert(src, join_cols=["id"])
    assert len(tbl.snapshots()) == before
    assert tbl.scan().count() == 0
    ok = pa.table({"id": pa.array([1], type=pa.int32()), "name": ["n"]})
    assert tbl.upsert(ok, join_cols=["id"]) == UpsertResult(rows_updated=0, rows_inserted=1)


def test_upsert_inside_rolled_back_transaction_writes_nothing(catalog: Catalog, table: Table) -> None:
    table.append(_make_arrow_table([1], ["alice"], [10]))
    txn = catalog.begin_transaction()
    result = table.upsert(_make_arrow_table([1, 2], ["a2", "bob"], [11, 20]), join_cols=["id"])
    assert result == UpsertResult(rows_updated=1, rows_inserted=1)
    txn.rollback()
    assert _sorted_rows(table) == [{"id": 1, "name": "alice", "value": 10}]


def _rows_by_id(table: Table) -> dict[int, dict[str, object]]:
    return {row["id"]: row for row in table.scan().to_arrow().to_pylist()}


@pytest.fixture()
def two_string_table(catalog: Catalog) -> Table:
    """Table whose non-key columns share a type, so a positional mix-up cannot fail loudly."""
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
        NestedField(field_id=3, name="nick", field_type=StringType()),
    )
    tbl = catalog.create_table("upsert_two_str", schema)
    tbl.append(
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "name": pa.array(["alice", "bob"], type=pa.string()),
                "nick": pa.array(["ali", "bobby"], type=pa.string()),
            }
        )
    )
    return tbl


def test_upsert_insert_maps_reordered_columns_by_name(two_string_table: Table) -> None:
    """Regression for #114: the INSERT leg must map source columns by name, not position."""
    src = pa.Table.from_arrays(
        [pa.array([3], type=pa.int32()), pa.array(["carol-nick"]), pa.array(["carol-name"])],
        names=["id", "nick", "name"],
    )
    result = two_string_table.upsert(src, join_cols=["id"])
    assert result.rows_inserted == 1
    assert _rows_by_id(two_string_table)[3] == {"id": 3, "name": "carol-name", "nick": "carol-nick"}


def test_upsert_reordered_columns_update_and_insert_agree(two_string_table: Table) -> None:
    src = pa.Table.from_arrays(
        [pa.array(["bob-nick", "dave-nick"]), pa.array([2, 4], type=pa.int32()), pa.array(["bob-name", "dave-name"])],
        names=["nick", "id", "name"],
    )
    result = two_string_table.upsert(src, join_cols=["id"])
    assert (result.rows_updated, result.rows_inserted) == (1, 1)
    rows = _rows_by_id(two_string_table)
    assert rows[1] == {"id": 1, "name": "alice", "nick": "ali"}
    assert rows[2] == {"id": 2, "name": "bob-name", "nick": "bob-nick"}
    assert rows[4] == {"id": 4, "name": "dave-name", "nick": "dave-nick"}


def test_upsert_source_missing_nullable_column_raises(two_string_table: Table) -> None:
    before = _rows_by_id(two_string_table)
    src = pa.table({"id": pa.array([2, 3], type=pa.int32()), "name": pa.array(["bob-v2", "carol"])})
    with pytest.raises(ValueError, match=r"missing.*'nick'"):
        two_string_table.upsert(src, join_cols=["id"])
    assert _rows_by_id(two_string_table) == before


def test_upsert_source_missing_required_column_raises(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
        NestedField(field_id=3, name="code", field_type=StringType(), required=True),
    )
    tbl = catalog.create_table("upsert_req", schema)
    src = pa.table({"id": pa.array([1], type=pa.int32()), "name": pa.array(["alice"])})
    with pytest.raises(ValueError, match=r"missing.*'code'"):
        tbl.upsert(src, join_cols=["id"])
    assert tbl.scan().count() == 0


def test_upsert_source_extra_column_raises(two_string_table: Table) -> None:
    before = _rows_by_id(two_string_table)
    src = pa.table(
        {
            "id": pa.array([3], type=pa.int32()),
            "name": pa.array(["carol"]),
            "nick": pa.array(["c"]),
            "email": pa.array(["c@example.com"]),
        }
    )
    with pytest.raises(ValueError, match=r"not in table.*'email'"):
        two_string_table.upsert(src, join_cols=["id"])
    assert _rows_by_id(two_string_table) == before


def test_upsert_column_names_differing_only_in_case(two_string_table: Table) -> None:
    """DuckDB resolves identifiers case-insensitively; upsert matches columns the same way."""
    src = pa.Table.from_arrays(
        [pa.array(["dave-nick"]), pa.array(["dave-name"]), pa.array([4], type=pa.int32())],
        names=["NICK", "Name", "ID"],
    )
    result = two_string_table.upsert(src, join_cols=["ID"])
    assert result.rows_inserted == 1
    assert _rows_by_id(two_string_table)[4] == {"id": 4, "name": "dave-name", "nick": "dave-nick"}


def test_upsert_source_columns_colliding_case_insensitively_raises(two_string_table: Table) -> None:
    src = pa.Table.from_arrays(
        [pa.array([3], type=pa.int32()), pa.array(["a"]), pa.array(["b"]), pa.array(["c"])],
        names=["id", "name", "NAME", "nick"],
    )
    with pytest.raises(ValueError, match=r"duplicate.*'NAME'"):
        two_string_table.upsert(src, join_cols=["id"])


def test_upsert_reordered_columns_needing_quotes(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="key id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name='say "hi"', field_type=StringType()),
        NestedField(field_id=3, name="select", field_type=StringType()),
    )
    tbl = catalog.create_table("upsert_quoted", schema)
    tbl.append(pa.table({"key id": pa.array([1], type=pa.int32()), 'say "hi"': ["h1"], "select": ["s1"]}))
    src = pa.table(
        {"select": ["s1-v2", "s2"], 'say "hi"': ["h1-v2", "h2"], "key id": pa.array([1, 2], type=pa.int32())}
    )
    result = tbl.upsert(src, join_cols=["key id"])
    assert (result.rows_updated, result.rows_inserted) == (1, 1)
    rows = sorted(tbl.scan().to_arrow().to_pylist(), key=lambda r: r["key id"])
    assert rows == [
        {"key id": 1, 'say "hi"': "h1-v2", "select": "s1-v2"},
        {"key id": 2, 'say "hi"': "h2", "select": "s2"},
    ]


def test_upsert_columns_differing_only_in_non_ascii_case(catalog: Catalog) -> None:
    """DuckDB folds identifier case for ASCII only, so "ä" and "Ä" are distinct columns."""
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="ä", field_type=StringType()),
        NestedField(field_id=3, name="Ä", field_type=StringType()),
    )
    tbl = catalog.create_table("upsert_umlaut", schema)
    tbl.append(pa.table({"id": pa.array([1], type=pa.int32()), "ä": ["lower-1"], "Ä": ["upper-1"]}))
    src = pa.table(
        {"Ä": ["upper-1x", "upper-2"], "id": pa.array([1, 2], type=pa.int32()), "ä": ["lower-1x", "lower-2"]}
    )
    result = tbl.upsert(src, join_cols=["id"])
    assert (result.rows_updated, result.rows_inserted) == (1, 1)
    assert _rows_by_id(tbl) == {
        1: {"id": 1, "ä": "lower-1x", "Ä": "upper-1x"},
        2: {"id": 2, "ä": "lower-2", "Ä": "upper-2"},
    }


def test_upsert_non_ascii_case_mismatch_raises(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="É", field_type=StringType()),
    )
    tbl = catalog.create_table("upsert_accent", schema)
    src = pa.table({"id": pa.array([1], type=pa.int32()), "é": ["x"]})
    with pytest.raises(ValueError, match=r"missing from source: \['É'\]; not in table: \['é'\]"):
        tbl.upsert(src, join_cols=["id"])
    assert tbl.scan().count() == 0


def test_upsert_column_type_unknown_to_schema_parser(catalog: Catalog) -> None:
    """A column added after the handle was loaded, of a type Schema cannot parse, must not block upsert."""
    tbl = catalog.create_table(
        "upsert_variant",
        Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType()),
        ),
    )
    catalog.connection.execute(f"ALTER TABLE {tbl.fully_qualified_name} ADD COLUMN v VARIANT")
    src = pa.table({"v": ["hello"], "id": pa.array([1], type=pa.int32()), "name": ["alice"]})
    result = tbl.upsert(src, join_cols=["id"])
    assert result.rows_inserted == 1
    assert catalog.connection.execute(f"SELECT id, name, v::VARCHAR FROM {tbl.fully_qualified_name}").fetchall() == [
        (1, "alice", "hello")
    ]


def test_upsert_on_dropped_table_raises_no_such_table(catalog: Catalog, table: Table) -> None:
    catalog.drop_table(("main", "upsert_tbl"))
    with pytest.raises(NoSuchTableError):
        table.upsert(_make_arrow_table([1], ["alice"], [10]), join_cols=["id"])


def test_upsert_on_renamed_table_raises_no_such_table(catalog: Catalog, table: Table) -> None:
    catalog.rename_table(("main", "upsert_tbl"), ("main", "upsert_tbl_renamed"))
    with pytest.raises(NoSuchTableError):
        table.upsert(_make_arrow_table([1], ["alice"], [10]), join_cols=["id"])
    assert catalog.load_table(("main", "upsert_tbl_renamed")).scan().count() == 0


@pytest.mark.parametrize("identifier", [("MAIN", "upsert_tbl"), ("main", "UPSERT_TBL"), ("Main", "Upsert_Tbl")])
def test_upsert_through_handle_spelled_in_other_ascii_case(
    catalog: Catalog, table: Table, identifier: tuple[str, str]
) -> None:
    """DuckDB resolves "MAIN"."UPSERT_TBL" to main.upsert_tbl, so a handle spelled that way must upsert."""
    table.append(_make_arrow_table([1], ["alice"], [10]))
    handle = Table(identifier, table.schema, catalog)
    result = handle.upsert(_make_arrow_table([1, 2], ["alice-v2", "bob"], [11, 20]), join_cols=["id"])
    assert (result.rows_updated, result.rows_inserted) == (1, 1)
    assert _rows_by_id(table) == {
        1: {"id": 1, "name": "alice-v2", "value": 11},
        2: {"id": 2, "name": "bob", "value": 20},
    }


def test_upsert_through_handle_created_in_other_ascii_case(catalog: Catalog) -> None:
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType()),
        NestedField(field_id=3, name="value", field_type=IntegerType()),
    )
    handle = catalog.create_table(("MAIN", "t"), schema)
    result = handle.upsert(_make_arrow_table([1], ["alice"], [10]), join_cols=["id"])
    assert result.rows_inserted == 1


def test_upsert_through_catalog_spelled_in_other_ascii_case(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    tbl = Catalog("Mixed_Cat", str(tmp_path / "meta.duckdb"), data_path=str(data_dir)).create_table(
        "t", Schema(NestedField(field_id=1, name="id", field_type=IntegerType(), required=True))
    )
    assert tbl.upsert(pa.table({"id": pa.array([1], type=pa.int32())}), join_cols=["id"]).rows_inserted == 1


def test_upsert_through_handle_differing_only_in_non_ascii_case_raises(catalog: Catalog) -> None:
    """DuckDB does not fold "Ä" to "ä", so a handle for "Ä" must not resolve to table "ä"."""
    catalog.create_table("ä", Schema(NestedField(field_id=1, name="id", field_type=IntegerType(), required=True)))
    handle = Table(("main", "Ä"), catalog.load_table("ä").schema, catalog)
    with pytest.raises(NoSuchTableError):
        handle.upsert(pa.table({"id": pa.array([1], type=pa.int32())}), join_cols=["id"])


@pytest.mark.parametrize(
    ("join_cols", "message"),
    [
        ([], r"join_cols must not be empty"),
        (["nope"], r"join_cols not in table .*: \['nope'\]"),
        (["id", "ID"], r"duplicate join_cols.*'ID'"),
    ],
)
def test_upsert_invalid_join_cols_raise(table: Table, join_cols: list[str], message: str) -> None:
    table.append(_make_arrow_table([1], ["alice"], [10]))
    with pytest.raises(ValueError, match=message):
        table.upsert(_make_arrow_table([1, 2], ["alice-v2", "bob"], [11, 20]), join_cols=join_cols)
    assert _rows_by_id(table) == {1: {"id": 1, "name": "alice", "value": 10}}


def test_upsert_join_col_spelled_in_other_case_is_not_updated(catalog: Catalog) -> None:
    """join_cols=["ID"] against column "id": the key must not leak into UPDATE SET."""
    tbl = catalog.create_table(
        "upsert_key_only", Schema(NestedField(field_id=1, name="id", field_type=IntegerType(), required=True))
    )
    tbl.append(pa.table({"id": pa.array([1], type=pa.int32())}))
    snapshot_before = tbl.current_snapshot()
    assert snapshot_before is not None
    result = tbl.upsert(pa.table({"id": pa.array([1], type=pa.int32())}), join_cols=["ID"])
    assert result.rows_inserted == 0
    snapshot_after = tbl.current_snapshot()
    assert snapshot_after is not None
    # Only the key matched and there is nothing else to update, so no write happened.
    assert snapshot_after.snapshot_id == snapshot_before.snapshot_id


def test_upsert_reordered_struct_column(catalog: Catalog) -> None:
    """Top-level columns map by name; struct sub-fields are cast by name by DuckDB."""
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
        NestedField(
            field_id=2,
            name="addr",
            field_type=StructType(
                fields=(
                    NestedField(field_id=3, name="city", field_type=StringType()),
                    NestedField(field_id=4, name="street", field_type=StringType()),
                )
            ),
        ),
        NestedField(field_id=5, name="tag", field_type=StringType()),
    )
    tbl = catalog.create_table("upsert_struct", schema)
    swapped = pa.struct([("street", pa.string()), ("city", pa.string())])
    src = pa.table(
        {
            "tag": ["t1"],
            "addr": pa.array([{"street": "Main St", "city": "Springfield"}], type=swapped),
            "id": pa.array([1], type=pa.int32()),
        }
    )
    tbl.upsert(src, join_cols=["id"])
    assert tbl.scan().to_arrow().to_pylist() == [
        {"id": 1, "addr": {"city": "Springfield", "street": "Main St"}, "tag": "t1"}
    ]


def test_upsert_large_batch(table: Table) -> None:
    # Insert 500 rows
    ids_initial = list(range(500))
    names_initial = [f"name_{i}" for i in ids_initial]
    values_initial = [i * 10 for i in ids_initial]
    df1 = pa.table(
        {
            "id": pa.array(ids_initial, type=pa.int32()),
            "name": pa.array(names_initial, type=pa.string()),
            "value": pa.array(values_initial, type=pa.int32()),
        }
    )
    table.append(df1)
    # Upsert 500 rows: 250 update (id 0-249), 250 insert (id 500-749)
    ids_upsert = list(range(250)) + list(range(500, 750))
    names_upsert = [f"updated_{i}" for i in range(250)] + [f"new_{i}" for i in range(500, 750)]
    values_upsert = [i * 100 for i in range(250)] + [i * 10 for i in range(500, 750)]
    df2 = pa.table(
        {
            "id": pa.array(ids_upsert, type=pa.int32()),
            "name": pa.array(names_upsert, type=pa.string()),
            "value": pa.array(values_upsert, type=pa.int32()),
        }
    )
    result = table.upsert(df2, join_cols=("id",))
    assert result.rows_inserted == 250
    assert result.rows_updated == 250
    data = table.scan().to_arrow()
    assert data.num_rows == 750


def test_upsert_empty_source(table: Table) -> None:
    df1 = _make_arrow_table([1, 2], ["alice", "bob"], [10, 20])
    table.append(df1)
    empty_df = pa.table(
        {
            "id": pa.array([], type=pa.int32()),
            "name": pa.array([], type=pa.string()),
            "value": pa.array([], type=pa.int32()),
        }
    )
    result = table.upsert(empty_df, join_cols=("id",))
    assert result.rows_inserted == 0
    assert result.rows_updated == 0
    data = table.scan().to_arrow()
    assert data.num_rows == 2
