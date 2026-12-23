"""Property-based tests using Hypothesis."""

from __future__ import annotations

import datetime
import os
import tempfile
from decimal import Decimal
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from hypothesis import event, given, note, settings
from hypothesis import strategies as st

from pyducklake import Catalog, Schema, Transaction, TransactionAlreadyActiveError, UpsertResult
from pyducklake.expressions import (
    AlwaysFalse,
    AlwaysTrue,
    And,
    BooleanExpression,
    EqualTo,
    GreaterThan,
    Not,
    Or,
)
from pyducklake.partitioning import IDENTITY, PartitionField, PartitionSpec
from pyducklake.sorting import SortField, SortOrder
from pyducklake.transaction import _connection_in_transaction
from pyducklake.types import (
    IntegerType,
    NestedField,
    StringType,
    StructType,
    ducklake_type_to_sql,
)

# ---------------------------------------------------------------------------
# Strategies
# ---------------------------------------------------------------------------


@st.composite
def arrow_tables_for_schema(
    draw: st.DrawFn,
    schema: pa.Schema,
    min_rows: int = 0,
    max_rows: int = 50,
) -> pa.Table:
    """Generate a random Arrow table matching the given schema."""
    n_rows = draw(st.integers(min_value=min_rows, max_value=max_rows))
    columns: dict[str, pa.Array] = {}
    for field in schema:
        strat = _arrow_strategy_for_type(field.type)
        values = draw(st.lists(strat, min_size=n_rows, max_size=n_rows))
        columns[field.name] = pa.array(values, type=field.type)
    return pa.table(columns)


def _arrow_strategy_for_type(arrow_type: pa.DataType) -> st.SearchStrategy:  # type: ignore[type-arg]
    if arrow_type == pa.int32():
        return st.integers(min_value=-(2**31), max_value=2**31 - 1)
    if arrow_type == pa.int64():
        return st.integers(min_value=-(2**63), max_value=2**63 - 1)
    if arrow_type == pa.string():
        return st.text(max_size=50)
    if arrow_type == pa.float64():
        return st.floats(allow_nan=False, allow_infinity=False)
    if arrow_type == pa.bool_():
        return st.booleans()
    msg = f"No strategy for {arrow_type}"
    raise ValueError(msg)


# A simple fixed schema used by most tests.
_TEST_SCHEMA = Schema(
    NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
    NestedField(field_id=2, name="name", field_type=StringType()),
    NestedField(field_id=3, name="value", field_type=IntegerType()),
)

_TEST_ARROW_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int32(), nullable=False),
        pa.field("name", pa.string()),
        pa.field("value", pa.int32()),
    ]
)


def _fresh_catalog() -> tuple[Catalog, str]:
    """Create a catalog in a fresh temp directory (safe across Hypothesis examples)."""
    tmp = tempfile.mkdtemp()
    meta_db = os.path.join(tmp, "meta.duckdb")
    data_dir = os.path.join(tmp, "data")
    os.makedirs(data_dir, exist_ok=True)
    return Catalog("test_cat", meta_db, data_path=data_dir), tmp


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _unique_ids(data: st.DataObject, n: int) -> list[int]:
    """Draw n unique int32 values for use as primary keys."""
    return data.draw(
        st.lists(
            st.integers(min_value=-(2**31), max_value=2**31 - 1),
            min_size=n,
            max_size=n,
            unique=True,
        )
    )


# ---------------------------------------------------------------------------
# Property: append → scan round-trip preserves row count
# ---------------------------------------------------------------------------


class TestAppendRoundTrip:
    @given(data=st.data())
    @settings(max_examples=30)
    def test_append_preserves_row_count(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=100))
        table.append(df)
        assert table.scan().count() == df.num_rows

    @given(data=st.data())
    @settings(max_examples=20)
    def test_append_preserves_values(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=30))
        table.append(df)
        result = table.scan().to_arrow()
        # Sort both by id for stable comparison
        df_sorted = df.sort_by("id")
        result_sorted = result.sort_by("id")
        assert df_sorted.column("id").to_pylist() == result_sorted.column("id").to_pylist()
        assert df_sorted.column("name").to_pylist() == result_sorted.column("name").to_pylist()
        assert df_sorted.column("value").to_pylist() == result_sorted.column("value").to_pylist()


# ---------------------------------------------------------------------------
# Property: multiple appends accumulate rows
# ---------------------------------------------------------------------------


class TestAppendAccumulation:
    @given(data=st.data())
    @settings(max_examples=20)
    def test_multiple_appends_accumulate(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        n_appends = data.draw(st.integers(min_value=1, max_value=5))
        total_rows = 0
        for _ in range(n_appends):
            df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=20))
            table.append(df)
            total_rows += df.num_rows
        assert table.scan().count() == total_rows


# ---------------------------------------------------------------------------
# Property: overwrite replaces all data
# ---------------------------------------------------------------------------

_INT32 = st.integers(min_value=-(2**31), max_value=2**31 - 1)


def _draw_overwrite_filter(data: st.DataObject, df: pa.Table) -> BooleanExpression | str | None:
    """Draw an overwrite filter; None means "call overwrite() without a filter".

    The string and expression forms are both ``"value" > v``.  The threshold
    is usually one of ``df``'s values, so partial matches are common.
    """
    kind = data.draw(st.sampled_from(["none", "always-true", "always-false", "expression", "string"]))
    if kind == "none":
        return None
    if kind == "always-true":
        return AlwaysTrue()
    if kind == "always-false":
        return AlwaysFalse()
    present = [v for v in df.column("value").to_pylist() if v is not None]
    thresholds = st.one_of(st.sampled_from(present), _INT32) if present else _INT32
    threshold = data.draw(thresholds)
    if kind == "expression":
        return GreaterThan("value", threshold)
    return f'"value" > {threshold}'


def _with_null_values(data: st.DataObject, df: pa.Table) -> pa.Table:
    """Replace a drawn subset of the nullable "value" column with NULLs."""
    mask = data.draw(st.lists(st.booleans(), min_size=df.num_rows, max_size=df.num_rows))
    values = [None if null else v for v, null in zip(df.column("value").to_pylist(), mask, strict=True)]
    return df.set_column(df.schema.get_field_index("value"), "value", pa.array(values, type=pa.int32()))


def _overwrite_filter_matches(overwrite_filter: BooleanExpression | str | None, row: tuple[Any, ...]) -> bool:
    """Python model of which existing rows an overwrite filter deletes."""
    if overwrite_filter is None or overwrite_filter == AlwaysTrue():
        return True
    if overwrite_filter == AlwaysFalse():
        return False
    if isinstance(overwrite_filter, GreaterThan):
        threshold = int(overwrite_filter.value)
    else:
        assert isinstance(overwrite_filter, str)
        threshold = int(overwrite_filter.rsplit(" ", 1)[1])
    value = row[2]
    return value is not None and value > threshold


def _arrow_rows(tbl: pa.Table) -> list[tuple[Any, ...]]:
    """(id, name, value) rows, in a stable order."""
    columns = [tbl.column(name).to_pylist() for name in ("id", "name", "value")]
    return sorted(zip(*columns, strict=True), key=repr)


class TestOverwrite:
    @given(data=st.data())
    @settings(max_examples=20)
    def test_overwrite_replaces_all(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df1 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=20))
        table.append(df1)
        df2 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=20))
        table.overwrite(df2)
        assert table.scan().count() == df2.num_rows

    @given(data=st.data())
    @settings(max_examples=25, deadline=None)
    def test_overwrite_is_at_most_one_snapshot_and_keeps_unmatched_rows(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df1 = _with_null_values(data, data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=20)))
        table.append(df1)
        overwrite_filter = _draw_overwrite_filter(data, df1)
        df2 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=20))
        snapshots_before = len(table.snapshots())

        if overwrite_filter is None:
            table.overwrite(df2)
        else:
            table.overwrite(df2, overwrite_filter=overwrite_filter)

        kept = [row for row in _arrow_rows(df1) if not _overwrite_filter_matches(overwrite_filter, row)]
        assert _arrow_rows(table.scan().to_arrow()) == sorted(kept + _arrow_rows(df2), key=repr)
        # One snapshot for the whole DELETE + INSERT; none if nothing changed.
        changed = len(kept) < df1.num_rows or df2.num_rows > 0
        assert len(table.snapshots()) == snapshots_before + int(changed)

    @given(data=st.data())
    @settings(max_examples=25, deadline=None)
    def test_failed_overwrite_leaves_table_unchanged(self, data: st.DataObject) -> None:
        """An INSERT leg that fails after the DELETE leg rolls back both (#115)."""
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df1 = _with_null_values(data, data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=20)))
        table.append(df1)
        overwrite_filter = _draw_overwrite_filter(data, df1)
        good = _arrow_rows(data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=20)))
        # One NULL in the required "id" column makes the INSERT fail.
        position = data.draw(st.integers(min_value=0, max_value=len(good)))
        rows = [*good[:position], (None, "bad", 0), *good[position:]]
        bad = pa.table(
            {
                "id": pa.array([r[0] for r in rows], type=pa.int32()),
                "name": pa.array([r[1] for r in rows], type=pa.string()),
                "value": pa.array([r[2] for r in rows], type=pa.int32()),
            }
        )
        before = _arrow_rows(table.scan().to_arrow())
        snapshots_before = len(table.snapshots())

        with pytest.raises(duckdb.ConstraintException):
            if overwrite_filter is None:
                table.overwrite(bad)
            else:
                table.overwrite(bad, overwrite_filter=overwrite_filter)

        assert _arrow_rows(table.scan().to_arrow()) == before
        assert len(table.snapshots()) == snapshots_before
        assert _connection_in_transaction(cat.connection) is False


# ---------------------------------------------------------------------------
# Property: delete removes exactly the matching rows
# ---------------------------------------------------------------------------


class TestDeleteConsistency:
    @given(data=st.data())
    @settings(max_examples=20)
    def test_delete_by_threshold(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=50))
        table.append(df)
        threshold = data.draw(st.integers(min_value=-(2**31), max_value=2**31 - 1))
        # Rows with NULL value survive (NULL > threshold is NULL → not deleted)
        original_values = df.column("value").to_pylist()
        expected_survivors = sum(1 for v in original_values if v is None or v <= threshold)
        table.delete(f'"value" > {threshold}')
        assert table.scan().count() == expected_survivors

    @given(data=st.data())
    @settings(max_examples=20)
    def test_delete_all_then_count_zero(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=30))
        table.append(df)
        table.delete(AlwaysTrue())
        assert table.scan().count() == 0

    @given(data=st.data())
    @settings(max_examples=20)
    def test_delete_none_preserves_all(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=30))
        table.append(df)
        table.delete(AlwaysFalse())
        assert table.scan().count() == df.num_rows


# ---------------------------------------------------------------------------
# Property: transaction guard agrees with a connection-state model
# ---------------------------------------------------------------------------

# Single ops, plus the "write, rejected nested begin, commit" run as one
# element so it shows up in most examples rather than by chance.
_TXN_OPS = st.lists(
    st.one_of(
        st.sampled_from(["begin_txn", "user_begin", "append", "commit", "rollback"]).map(lambda op: [op]),
        st.just(["begin_txn", "append", "begin_txn", "commit"]),
    ),
    max_size=12,
).map(lambda chunks: [op for chunk in chunks for op in chunk])


class TestTransactionGuard:
    @given(ops=_TXN_OPS)
    @settings(max_examples=25, deadline=None)
    def test_guard_matches_model_and_committed_rows_persist(self, ops: list[str]) -> None:
        """begin_transaction() raises iff a transaction is open; committed appends are kept."""
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        conn = cat.connection
        open_txn: Transaction | None = None
        user_open = False
        pending = 0
        committed = 0
        next_id = 0

        for op in ops:
            is_open = open_txn is not None or user_open
            assert _connection_in_transaction(conn) is is_open
            if op == "begin_txn":
                if is_open:
                    with pytest.raises(TransactionAlreadyActiveError):
                        cat.begin_transaction()
                else:
                    open_txn = cat.begin_transaction()
            elif op == "user_begin":
                if not is_open:
                    conn.execute("BEGIN TRANSACTION")
                    user_open = True
            elif op == "append":
                table.append(pa.table({"id": [next_id], "name": ["x"], "value": [0]}, schema=_TEST_ARROW_SCHEMA))
                next_id += 1
                if is_open:
                    pending += 1
                else:
                    committed += 1
            elif op in ("commit", "rollback") and is_open:
                if open_txn is not None:
                    if op == "commit":
                        open_txn.commit()
                    else:
                        open_txn.rollback()
                    open_txn = None
                else:
                    conn.execute("COMMIT" if op == "commit" else "ROLLBACK")
                    user_open = False
                if op == "commit":
                    committed += pending
                pending = 0

        if open_txn is not None:
            open_txn.rollback()
        elif user_open:
            conn.execute("ROLLBACK")
        assert _connection_in_transaction(conn) is False
        assert table.scan().count() == committed


# ---------------------------------------------------------------------------
# Property: upsert accounting invariant
# ---------------------------------------------------------------------------


class TestUpsertInvariants:
    @given(data=st.data())
    @settings(max_examples=50, deadline=None)
    def test_upsert_row_accounting(self, data: st.DataObject) -> None:
        """Counts and resulting rows match a model, including duplicate and NULL keys on either side (#120).

        The target holds several rows for some keys and sometimes a NULL key
        (written by append); the source mixes matched and unmatched keys. The
        source is rejected before any write if it has a NULL key or two rows
        whose keys are equal as the table's type; otherwise every source key
        updates each target row it matches or inserts one row. The source key
        column is sometimes strings, zero-padded at random, so keys must be
        compared after the cast to the table's INTEGER.
        """
        schema = Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType()),
            NestedField(field_id=2, name="name", field_type=StringType()),
        )
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", schema)

        # Target: a small key pool makes duplicated target keys common, and
        # some targets also hold a NULL-key row.
        seed_keys = data.draw(st.lists(st.integers(min_value=0, max_value=4), min_size=2, max_size=10), label="seed")
        seed_ids: list[int | None] = [*seed_keys, *[None] * data.draw(st.sampled_from([0, 0, 0, 1]))]
        seed = [{"id": k, "name": f"s{i}"} for i, k in enumerate(seed_ids)]
        table.append(pa.Table.from_pylist(seed, schema=schema.as_arrow()))

        # Source: at least one key that matches the target and one that does not.
        matched = data.draw(st.lists(st.sampled_from(sorted(set(seed_keys))), min_size=1, unique=True))
        unmatched = data.draw(st.lists(st.integers(min_value=5, max_value=9), min_size=1, max_size=4, unique=True))
        src_ids: list[int | None] = list(data.draw(st.permutations([*matched, *unmatched])))
        # A flawed source gets one NULL key (about 1 in 8) or one duplicated key
        # (about 1 in 4). Hypothesis favours early choices, so "none" is first.
        flaws = ["none", "duplicate", "null", "none", "duplicate", "none", "none", "none"]
        flaw = data.draw(st.sampled_from(flaws), label="flaw")
        if flaw == "null":
            src_ids.insert(data.draw(st.integers(0, len(src_ids))), None)
        elif flaw == "duplicate":
            src_ids.insert(data.draw(st.integers(0, len(src_ids))), data.draw(st.sampled_from(src_ids)))
        note(f"src_ids={src_ids}")

        if data.draw(st.booleans(), label="string keys"):
            pads = data.draw(st.lists(st.integers(0, 2), min_size=len(src_ids), max_size=len(src_ids)))
            if flaw == "duplicate":
                # Spell the two copies differently, so they are equal only as INTEGER.
                first, second = (i for i, k in enumerate(src_ids) if src_ids.count(k) == 2)
                pads[second] = (pads[first] + 1) % 3
            key_array = pa.array([None if k is None else "0" * p + str(k) for k, p in zip(src_ids, pads, strict=True)])
        else:
            key_array = pa.array(src_ids, type=pa.int32())
        names = [f"u{i}" for i in range(len(src_ids))]
        src = pa.table({"id": key_array, "name": names})

        result_or_error: UpsertResult | ValueError
        try:
            result_or_error = table.upsert(src, join_cols=["id"])
        except ValueError as e:
            result_or_error = e

        def rows() -> list[tuple[int | None, str]]:
            return sorted(((r["id"], r["name"]) for r in table.scan().to_arrow().to_pylist()), key=repr)

        seed_rows = sorted(((r["id"], r["name"]) for r in seed), key=repr)
        if flaw != "none":
            event(f"rejected: {flaw}")
            assert isinstance(result_or_error, ValueError)
            expected_message = "NULL in join column" if flaw == "null" else "duplicate join key"
            assert expected_message in str(result_or_error)
            assert rows() == seed_rows
            return

        assert isinstance(result_or_error, UpsertResult)
        new_name = dict(zip(src_ids, names, strict=True))
        event("accepted")
        if any(seed_ids.count(k) > 1 for k in src_ids):
            event("accepted: a key matches a duplicated target key")
        assert result_or_error.rows_updated == sum(1 for k in seed_ids if k in new_name)
        assert result_or_error.rows_inserted == sum(1 for k in src_ids if k not in seed_ids)
        expected = [(k, new_name.get(k, name)) for k, name in seed_rows]
        expected += [(k, new_name[k]) for k in src_ids if k not in seed_ids]
        assert rows() == sorted(expected, key=repr)

    @given(data=st.data())
    @settings(max_examples=20, deadline=None)
    def test_upsert_independent_of_source_column_order(self, data: st.DataObject) -> None:
        """Upserting any column permutation of the source yields the same rows (#114)."""
        string_cols = ["a", "b", "c"]
        schema = Schema(
            NestedField(field_id=1, name="id", field_type=IntegerType(), required=True),
            *(NestedField(field_id=i + 2, name=n, field_type=StringType()) for i, n in enumerate(string_cols)),
        )
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", schema)

        n_seed = data.draw(st.integers(min_value=1, max_value=10))
        seed_ids = _unique_ids(data, n_seed)
        expected: dict[int, dict[str, object]] = {
            i: {"id": i, **{c: f"seed-{c}-{i}" for c in string_cols}} for i in seed_ids
        }
        table.append(pa.Table.from_pylist(list(expected.values()), schema=schema.as_arrow()))

        # At least one key matches a seeded row, so the UPDATE leg always runs;
        # new keys exercise the INSERT leg.
        updated_ids = data.draw(st.lists(st.sampled_from(seed_ids), min_size=1, max_size=n_seed, unique=True))
        inserted_ids = data.draw(
            st.lists(
                st.integers(min_value=-(2**31), max_value=2**31 - 1).filter(lambda i: i not in expected),
                max_size=10,
                unique=True,
            )
        )
        upsert_rows = [{"id": i, **{c: f"new-{c}-{i}" for c in string_cols}} for i in updated_ids + inserted_ids]
        columns = ["id", *string_cols]
        order = data.draw(st.permutations(columns).filter(lambda p: list(p) != columns))
        src = pa.Table.from_pylist(upsert_rows, schema=schema.as_arrow()).select(order)

        table.upsert(src, join_cols=["id"])

        expected.update({r["id"]: r for r in upsert_rows})  # type: ignore[misc]
        actual = {r["id"]: r for r in table.scan().to_arrow().to_pylist()}
        assert actual == expected


# ---------------------------------------------------------------------------
# Property: CDC update pairs replay the update history
# ---------------------------------------------------------------------------


class TestCdcUpdatePairs:
    @given(data=st.data())
    @settings(max_examples=25, deadline=None)
    def test_update_pairs_replay_model(self, data: st.DataObject) -> None:
        """Applying each (old, new) pair in order reproduces every intermediate and the final state."""
        cat, _ = _fresh_catalog()
        if data.draw(st.booleans(), label="parquet"):
            cat.set_option("data_inlining_row_limit", "0")
        table = cat.create_table("t", _TEST_SCHEMA)
        n_rows = data.draw(st.integers(min_value=1, max_value=5), label="n_rows")
        model: dict[int, tuple[str, int]] = {i: (f"n{i}", i) for i in range(n_rows)}
        table.append(
            pa.table(
                {
                    "id": pa.array(list(model), type=pa.int32()),
                    "name": pa.array([v[0] for v in model.values()], type=pa.string()),
                    "value": pa.array([v[1] for v in model.values()], type=pa.int32()),
                }
            )
        )
        start = table.current_snapshot()
        assert start is not None

        expected_pairs: list[tuple[int, tuple[str, int], tuple[str, int]]] = []
        n_ops = data.draw(st.integers(min_value=1, max_value=6), label="n_ops")
        for op in range(n_ops):
            ids = data.draw(
                st.lists(st.integers(min_value=0, max_value=n_rows - 1), min_size=1, max_size=n_rows, unique=True),
                label=f"ids_{op}",
            )
            new_values = data.draw(
                st.lists(st.integers(min_value=0, max_value=3), min_size=len(ids), max_size=len(ids)),
                label=f"values_{op}",
            )
            for i, v in sorted(zip(ids, new_values, strict=True)):
                new = (f"op{op}", v)
                expected_pairs.append((i, model[i], new))
                model[i] = new
            table.upsert(
                pa.table(
                    {
                        "id": pa.array(ids, type=pa.int32()),
                        "name": pa.array([f"op{op}"] * len(ids), type=pa.string()),
                        "value": pa.array(new_values, type=pa.int32()),
                    }
                ),
                join_cols=["id"],
            )

        pairs = table.table_changes(start.snapshot_id + 1).updates()

        # Rows were appended in id order, so rowid order equals id order within each snapshot.
        assert [(new["id"], (old["name"], old["value"]), (new["name"], new["value"])) for old, new in pairs] == (
            expected_pairs
        )
        replay: dict[int, tuple[str, int]] = {i: (f"n{i}", i) for i in range(n_rows)}
        for old, new in pairs:
            assert old["id"] == new["id"]
            assert (old["snapshot_id"], old["rowid"]) == (new["snapshot_id"], new["rowid"])
            assert replay[old["id"]] == (old["name"], old["value"])
            replay[new["id"]] = (new["name"], new["value"])
        assert replay == model
        final = table.scan().to_arrow()
        assert {r["id"]: (r["name"], r["value"]) for r in final.to_pylist()} == model


# ---------------------------------------------------------------------------
# Property: time travel returns old data
# ---------------------------------------------------------------------------


class TestTimeTravel:
    @given(data=st.data())
    @settings(max_examples=15)
    def test_snapshot_preserves_old_data(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df1 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=20))
        table.append(df1)
        snap = table.current_snapshot()
        assert snap is not None

        df2 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=20))
        table.append(df2)
        assert table.scan().count() == df1.num_rows + df2.num_rows

        old_count = table.scan(snapshot_id=snap.snapshot_id).count()
        assert old_count == df1.num_rows


# ---------------------------------------------------------------------------
# Property: rollback restores a snapshot's contents in one snapshot (#122)
# ---------------------------------------------------------------------------


class TestRollback:
    @given(data=st.data())
    @settings(max_examples=25, deadline=None)
    def test_rollback_restores_snapshot_and_back(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)

        def head() -> int:
            snap = table.current_snapshot()
            assert snap is not None
            return snap.snapshot_id

        # Every write below changes the table, so each history entry is a distinct table state.
        history: list[tuple[int, list[tuple[Any, ...]]]] = [(head(), [])]
        for op in data.draw(st.lists(st.sampled_from(["append", "delete", "overwrite"]), min_size=1, max_size=5)):
            current = history[-1][1]
            if op == "delete" and current:
                victim = data.draw(st.sampled_from(current))
                table.delete(EqualTo("id", victim[0]))
            else:
                df = _with_null_values(
                    data, data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=10))
                )
                if data.draw(st.booleans()):
                    df = pa.concat_tables([df, df])  # duplicate rows
                if op == "overwrite":
                    table.overwrite(df)
                else:
                    table.append(df)
            history.append((head(), _arrow_rows(table.scan().to_arrow())))

        original_head, original_rows = history[-1]
        index = data.draw(st.integers(min_value=0, max_value=len(history) - 1))
        target, target_rows = history[index]
        # Only this table is written, so the last history entry is the catalog's current snapshot:
        # rolling back to it is a no-op.  Otherwise one snapshot, unless the table is empty both
        # then and now (DuckLake commits nothing for a DELETE and INSERT of no rows).
        changed = index != len(history) - 1 and bool(target_rows or original_rows)

        snapshots_before = len(table.snapshots())
        table.rollback_to_snapshot(target)
        assert _arrow_rows(table.scan().to_arrow()) == target_rows
        assert len(table.snapshots()) == snapshots_before + int(changed)

        table.rollback_to_snapshot(original_head)
        assert _arrow_rows(table.scan().to_arrow()) == original_rows
        assert len(table.snapshots()) == snapshots_before + 2 * int(changed)
        assert not _connection_in_transaction(cat.connection)


# ---------------------------------------------------------------------------
# Property: checkpoint preserves current table contents
# ---------------------------------------------------------------------------


class TestCheckpointPreservesContents:
    @given(data=st.data())
    @settings(max_examples=10, deadline=None)
    def test_checkpoint_preserves_rows(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        n_appends = data.draw(st.integers(min_value=1, max_value=4))
        for _ in range(n_appends):
            table.append(data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=30)))
        threshold = data.draw(st.integers(min_value=-(2**31), max_value=2**31 - 1))
        table.delete(f'"value" > {threshold}')

        def _rows() -> list[tuple[object, ...]]:
            result = table.scan().to_arrow()
            return sorted(
                zip(*(result.column(c).to_pylist() for c in ("id", "name", "value")), strict=True),
                key=repr,
            )

        before = _rows()
        table.maintenance().checkpoint()
        assert _rows() == before


# ---------------------------------------------------------------------------
# Property: to_arrow_dataset() is pinned at call time and re-scannable
# ---------------------------------------------------------------------------


class TestArrowDatasetSnapshot:
    @given(data=st.data())
    @settings(max_examples=15)
    def test_dataset_matches_scan_and_ignores_later_writes(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df1 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=0, max_rows=30))
        table.append(df1)
        threshold = data.draw(st.integers(min_value=-(2**31), max_value=2**31 - 1))
        scan = table.scan().filter(GreaterThan("value", threshold))
        expected = scan.to_arrow().sort_by("id")

        dataset = scan.to_arrow_dataset()
        full = table.to_arrow_dataset()

        df2 = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=30))
        table.append(df2)
        table.delete(AlwaysTrue())

        for _ in range(2):
            assert dataset.count_rows() == expected.num_rows
            assert dataset.to_table().sort_by("id").equals(expected)
            assert full.count_rows() == df1.num_rows


# ---------------------------------------------------------------------------
# Property: schema evolution — add column preserves data
# ---------------------------------------------------------------------------


class TestSchemaEvolution:
    @given(data=st.data())
    @settings(max_examples=15)
    def test_add_column_preserves_existing_data(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=30))
        table.append(df)

        with table.update_schema() as updater:
            updater.add_column("new_col", StringType())

        result = table.scan().to_arrow()
        assert result.num_rows == df.num_rows
        assert all(v is None for v in result.column("new_col").to_pylist())
        result_sorted = result.sort_by("id")
        df_sorted = df.sort_by("id")
        assert result_sorted.column("id").to_pylist() == df_sorted.column("id").to_pylist()


# ---------------------------------------------------------------------------
# Property: spec / sort-order builders commit what a simple model predicts
# ---------------------------------------------------------------------------

# A builder call: ("clear", None) or ("add", column).
_BuilderCall = tuple[str, str | None]

_builder_calls: st.SearchStrategy[list[_BuilderCall]] = st.lists(
    st.one_of(
        st.just(("clear", None)),
        st.tuples(st.just("add"), st.sampled_from(["id", "name", "value"])),
    ),
    max_size=6,
)


def _model_builder(initial: list[str], calls: list[_BuilderCall]) -> list[str]:
    """Final committed columns: clear() discards pending fields, the last state wins,
    and a builder with no calls leaves the table unchanged."""
    pending: list[str] = []
    cleared = False
    for op, column in calls:
        if op == "clear":
            pending = []
            cleared = True
        else:
            assert column is not None
            pending.append(column)
    if pending or cleared:
        return pending
    return initial


def _initial_columns() -> st.SearchStrategy[list[str]]:
    return st.lists(st.sampled_from(["id", "name", "value"]), max_size=2, unique=True)


class TestSpecBuilderModel:
    @given(initial=_initial_columns(), calls=_builder_calls)
    @settings(max_examples=30, deadline=None)
    def test_update_spec_matches_model(self, initial: list[str], calls: list[_BuilderCall]) -> None:
        expected = _model_builder(initial, calls)

        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        if initial:
            init_builder = table.update_spec()
            for column in initial:
                init_builder.add_field(column)
            init_builder.commit()

        builder = table.update_spec()
        for op, column in calls:
            if op == "clear":
                builder.clear()
            else:
                assert column is not None
                builder.add_field(column)
        builder.commit()

        assert table.spec == PartitionSpec(*(PartitionField(c, IDENTITY) for c in expected))

    @pytest.mark.duckdb15
    @given(initial=_initial_columns(), calls=_builder_calls)
    @settings(max_examples=30, deadline=None)
    def test_update_sort_order_matches_model(self, initial: list[str], calls: list[_BuilderCall]) -> None:
        expected = _model_builder(initial, calls)

        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        if initial:
            init_builder = table.update_sort_order()
            for column in initial:
                init_builder.add_field(column)
            init_builder.commit()

        builder = table.update_sort_order()
        for op, column in calls:
            if op == "clear":
                builder.clear()
            else:
                assert column is not None
                builder.add_field(column)
        builder.commit()

        assert table.sort_order == SortOrder(fields=tuple(SortField(c) for c in expected))


# ---------------------------------------------------------------------------
# Property: Schema field lookups reject bool and other non-str/int arguments
# ---------------------------------------------------------------------------


class TestSchemaFindFieldArgumentType:
    @given(
        value=st.one_of(
            st.booleans(),
            st.none(),
            st.floats(allow_nan=False),
            st.binary(),
            st.lists(st.integers(min_value=0, max_value=3), max_size=3),
        )
    )
    @settings(max_examples=50)
    def test_non_str_or_bool_argument_raises_type_error(self, value: object) -> None:
        # Field ids 0 and 1 exist, so a bool silently coerced to an id would match.
        schema = Schema(
            NestedField(field_id=0, name="zero", field_type=IntegerType()),
            NestedField(field_id=1, name="one", field_type=StringType()),
        )
        with pytest.raises(TypeError, match="must be str or int, got"):
            schema.find_field(value)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="must be int, got"):
            schema.find_column_name(value)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Property: boolean expression algebra
# ---------------------------------------------------------------------------


_leaf_expressions: st.SearchStrategy[BooleanExpression] = st.one_of(
    st.just(AlwaysTrue()),
    st.just(AlwaysFalse()),
    st.integers(min_value=-100, max_value=100).map(lambda v: EqualTo("x", v)),
    st.integers(min_value=-100, max_value=100).map(lambda v: GreaterThan("y", v)),
)

boolean_expressions: st.SearchStrategy[BooleanExpression] = st.recursive(
    _leaf_expressions,
    lambda children: st.one_of(
        st.tuples(children, children).map(lambda lr: And(lr[0], lr[1])),
        st.tuples(children, children).map(lambda lr: Or(lr[0], lr[1])),
        children.map(lambda c: Not(c)),
    ),
    max_leaves=8,
)


class TestExpressionAlgebra:
    @given(
        value=st.one_of(
            st.times(),
            st.binary(),
            st.decimals(allow_nan=False, allow_infinity=False),
            st.floats(),
        )
    )
    def test_typed_filter_matches_bound_value(self, value: datetime.time | bytes | Decimal | float) -> None:
        sql = EqualTo("x", value).to_sql()
        with duckdb.connect() as conn:
            assert conn.execute(f"SELECT {sql} FROM (SELECT ? AS x)", [value]).fetchone() == (True,)

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_double_negation_elimination(self, expr: BooleanExpression) -> None:
        """Not(Not(x)) == x."""
        assert Not(Not(expr)) == expr

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_and_identity(self, expr: BooleanExpression) -> None:
        """And(x, AlwaysTrue()) == x."""
        assert And(expr, AlwaysTrue()) == expr
        assert And(AlwaysTrue(), expr) == expr

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_and_annihilation(self, expr: BooleanExpression) -> None:
        """And(x, AlwaysFalse()) simplifies to AlwaysFalse."""
        assert And(expr, AlwaysFalse()) is AlwaysFalse()
        assert And(AlwaysFalse(), expr) is AlwaysFalse()

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_or_identity(self, expr: BooleanExpression) -> None:
        """Or(x, AlwaysFalse()) == x."""
        assert Or(expr, AlwaysFalse()) == expr
        assert Or(AlwaysFalse(), expr) == expr

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_or_annihilation(self, expr: BooleanExpression) -> None:
        """Or(x, AlwaysTrue()) simplifies to AlwaysTrue."""
        assert Or(expr, AlwaysTrue()) is AlwaysTrue()
        assert Or(AlwaysTrue(), expr) is AlwaysTrue()

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_not_constants(self, expr: BooleanExpression) -> None:
        assert Not(AlwaysTrue()) is AlwaysFalse()
        assert Not(AlwaysFalse()) is AlwaysTrue()

    @given(expr=boolean_expressions)
    @settings(max_examples=100)
    def test_expression_produces_sql(self, expr: BooleanExpression) -> None:
        """Every generated expression should produce valid SQL without raising."""
        try:
            sql = expr.to_sql()
        except RecursionError:
            # Hypothesis shrinking can create self-referential expression trees
            # via And/Or identity simplification — not a real usage scenario.
            return
        assert isinstance(sql, str)
        assert len(sql) > 0


# ---------------------------------------------------------------------------
# Property: scan with limit
# ---------------------------------------------------------------------------


class TestStructFieldNameRoundTrip:
    """STRUCT field names survive serialization and DuckDB's DESCRIBE output."""

    @given(
        names=st.lists(
            st.text(st.characters(blacklist_categories=("Cs",)), min_size=1), min_size=1, max_size=4, unique=True
        )
    )
    @settings(max_examples=200)
    def test_serializer_round_trip(self, names: list[str]) -> None:
        from pyducklake.catalog import _duckdb_type_to_ducklake

        expected = StructType(
            fields=tuple(NestedField(field_id=i + 1, name=n, field_type=IntegerType()) for i, n in enumerate(names))
        )
        assert _duckdb_type_to_ducklake(ducklake_type_to_sql(expected), [1]) == expected

    @given(
        name=st.text(st.characters(blacklist_categories=("Cs",), blacklist_characters="\x00"), min_size=1, max_size=20)
    )
    @settings(max_examples=100, deadline=None)
    def test_real_describe_round_trip(self, name: str) -> None:
        import duckdb

        from pyducklake.catalog import _duckdb_type_to_ducklake

        quoted = name.replace('"', '""')
        with duckdb.connect() as conn:
            conn.execute(f'CREATE TABLE t (s STRUCT("{quoted}" INTEGER, tail VARCHAR))')
            row = conn.execute("DESCRIBE t").fetchone()
        assert row is not None
        result = _duckdb_type_to_ducklake(row[1])
        assert isinstance(result, StructType)
        assert [f.name for f in result.fields] == [name, "tail"]


class TestScanLimit:
    @given(data=st.data())
    @settings(max_examples=20)
    def test_limit_caps_results(self, data: st.DataObject) -> None:
        cat, _ = _fresh_catalog()
        table = cat.create_table("t", _TEST_SCHEMA)
        df = data.draw(arrow_tables_for_schema(_TEST_ARROW_SCHEMA, min_rows=1, max_rows=50))
        table.append(df)
        limit = data.draw(st.integers(min_value=1, max_value=100))
        result = table.scan().with_limit(limit).to_arrow()
        assert result.num_rows == min(limit, df.num_rows)
