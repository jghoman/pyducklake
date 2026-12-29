"""Ducklake table representation."""

from __future__ import annotations

import operator
import string
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, SupportsIndex, runtime_checkable

import duckdb
import pyarrow as pa

from pyducklake.exceptions import NoSuchTableError
from pyducklake.expressions import AlwaysFalse, AlwaysTrue, BooleanExpression, format_timestamp_literal
from pyducklake.partitioning import PartitionSpec
from pyducklake.schema import Schema
from pyducklake.snapshot import Snapshot
from pyducklake.sorting import SortOrder
from pyducklake.transaction import join_or_begin_transaction

if TYPE_CHECKING:
    import pyarrow.dataset as ds

    from pyducklake.catalog import Catalog
    from pyducklake.cdc import ChangeSet
    from pyducklake.inspect import InspectTable
    from pyducklake.maintenance import MaintenanceTable
    from pyducklake.partitioning import UpdateSpec
    from pyducklake.scan import DataScan
    from pyducklake.schema_evolution import UpdateSchema
    from pyducklake.sorting import UpdateSortOrder


_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def _fold_identifier_case(name: str) -> str:
    """Fold case the way DuckDB compares identifiers: ASCII letters only, so "É" and "é" stay distinct."""
    return name.translate(_ASCII_LOWER)


def _fetch_int(conn: duckdb.DuckDBPyConnection, sql: str) -> int:
    """Run a statement that returns one integer and return it."""
    row = conn.execute(sql).fetchone()
    if row is None:
        raise RuntimeError(f"statement returned no row: {sql}")
    return int(row[0])


@runtime_checkable
class ArrowStreamExportable(Protocol):
    """Protocol for objects implementing the Arrow PyCapsule interface."""

    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any: ...


ArrowCompatible = pa.Table | ArrowStreamExportable

__all__ = ["ArrowCompatible", "ArrowStreamExportable", "Table", "UpsertResult"]


@dataclass(frozen=True)
class UpsertResult:
    """Result of an upsert operation: what the upsert's MERGE did to the target table.

    Attributes:
        rows_updated: Target rows the MERGE rewrote. A source key matching
            several target rows counts each of them. A rewrite counts even when
            it leaves the values as they were. When every column is a join
            column there is nothing to update, and this is 0.
        rows_inserted: Rows added, one per source row whose key matched no
            target row.

    ``rows_inserted`` is the change in the table's row count across the MERGE
    (an update deletes and re-inserts a row, so it does not change the count),
    and ``rows_updated`` is the MERGE's count of actions minus
    ``rows_inserted``. Inside a caller's transaction the counts and the MERGE
    read the same snapshot and the counts are exact. Outside one they are
    separate autocommit statements, so the counts are exact only if no other
    connection writes the table between them; a concurrent write in that
    window makes them wrong, and ``rows_updated`` can even come out negative.
    DuckLake has no key constraints, so a concurrent writer can also add rows
    with the same keys.
    """

    rows_updated: int
    rows_inserted: int


# Map-then-transaction attempts before rollback_to_snapshot gives up on a busy catalog.
_ROLLBACK_ATTEMPTS = 3

# DuckLake column_id -> (column name, column type, parent column_id)
_ColumnMap = dict[int, tuple[str, str, int | None]]


def _rollback_snapshot_id(value: object) -> int:
    """Return ``value`` as an int for SQL interpolation; reject bool and non-integers."""
    if isinstance(value, bool) or _is_numpy_bool(value) or not isinstance(value, SupportsIndex):
        raise TypeError(f"snapshot_id must be an integer, not {type(value).__name__}")
    try:
        return int(operator.index(value))
    except TypeError:  # an __index__ that raises
        raise TypeError(f"snapshot_id must be an integer, not {type(value).__name__}") from None


@dataclass(frozen=True)
class _CdcSnapshotBounds:
    start: int
    end: int | None


@dataclass(frozen=True)
class _CdcTimeBounds:
    start: datetime
    end: datetime | None


def _is_numpy_bool(value: object) -> bool:
    """Whether ``value`` is a numpy bool scalar, detected without importing numpy.

    Before numpy 2.3 its ``__index__`` converts to 0/1 (with a DeprecationWarning) instead of raising.
    The class is ``numpy.bool`` on numpy 2 and ``numpy.bool_`` on numpy 1.
    """
    return any(cls.__module__ == "numpy" and cls.__name__ in ("bool", "bool_") for cls in type(value).__mro__)


class Table:
    """Represents a loaded Ducklake table."""

    def __init__(
        self,
        identifier: tuple[str, str],
        schema: Schema,
        catalog: Catalog,
        *,
        sort_order: SortOrder | None = None,
    ) -> None:
        self._identifier = identifier
        self._schema = schema
        self._catalog = catalog
        self._sort_order_cache: SortOrder | None = sort_order

    @property
    def name(self) -> str:
        """Table name (without namespace)."""
        return self._identifier[1]

    @property
    def namespace(self) -> str:
        """Namespace (schema) name."""
        return self._identifier[0]

    @property
    def identifier(self) -> tuple[str, str]:
        """(namespace, table_name) tuple."""
        return self._identifier

    @property
    def schema(self) -> Schema:
        """Current table schema."""
        return self._schema

    @property
    def catalog(self) -> Catalog:
        """The catalog this table belongs to."""
        return self._catalog

    @property
    def fully_qualified_name(self) -> str:
        """catalog.namespace.table_name"""
        return self._catalog.fully_qualified_name(self._identifier[0], self._identifier[1])

    def current_snapshot(self) -> Snapshot | None:
        """Get current snapshot info. Returns None if table has no data."""
        snapshots = self.snapshots()
        if not snapshots:
            return None
        return snapshots[-1]

    def snapshots(self) -> list[Snapshot]:
        """List all catalog-level snapshots.

        Ducklake snapshots are catalog-wide (not per-table). Each snapshot
        represents a transaction that may have modified any table in the
        catalog. The table may not have changed in every returned snapshot.
        """
        catalog_name = self._catalog.name
        meta_schema = f"__ducklake_metadata_{catalog_name}"
        try:
            rows: list[tuple[Any, ...]] = self._catalog.fetchall(
                f"SELECT snapshot_id, snapshot_time, schema_version "
                f'FROM "{meta_schema}".ducklake_snapshot '
                f"ORDER BY snapshot_id"
            )
        except (duckdb.CatalogException, duckdb.BinderException):
            return []

        snapshots: list[Snapshot] = []
        for row in rows:
            snapshot_id = int(row[0])
            ts = row[1]
            if isinstance(ts, datetime):
                timestamp = ts
            else:
                timestamp = datetime.fromtimestamp(0, tz=UTC)

            schema_version = int(row[2]) if len(row) > 2 and row[2] is not None else None

            snapshots.append(
                Snapshot(
                    snapshot_id=snapshot_id,
                    timestamp=timestamp,
                    schema_version=schema_version,
                )
            )
        return snapshots

    def refresh(self) -> Table:
        """Reload schema and metadata from the catalog. Returns self."""
        self._schema = self._catalog.build_schema_from_describe(self._identifier[0], self._identifier[1])
        self._sort_order_cache = None
        return self

    # -- Rollback --------------------------------------------------------------

    def rollback_to_snapshot(self, snapshot_id: int) -> None:
        """Roll back the table's data to its state at ``snapshot_id``.

        Deletes every row and re-inserts the rows the table held at the
        snapshot, read by time travel.  Data written after that snapshot
        stays reachable by time travel until the snapshots are expired.

        Atomic: the DELETE and INSERT run in one transaction of their own and
        commit as one new snapshot; if either fails, the table is left as it
        was and the error is re-raised.  No snapshot is created when
        ``snapshot_id`` is the catalog's current snapshot (nothing is done),
        or when the table is empty both now and at the snapshot.  Otherwise
        the table is always rewritten, even if it has not changed since
        ``snapshot_id``: rolling back to an older snapshot adds a snapshot
        each time, including twice in a row to the same target.

        Cannot be used inside a transaction (a :class:`Transaction` or a raw
        ``BEGIN``): DuckLake time travel inside a transaction sees that
        transaction's own uncommitted writes, so the snapshot cannot be read
        reliably.  It raises :class:`DucklakeError` and leaves the open
        transaction untouched; commit or roll it back first.

        Only data is rolled back; the current schema, partitioning and sort
        order are kept.  Columns are matched by DuckLake column id, not by
        name or position:

        - a column renamed since keeps its values under the new name;
        - a column whose type was widened since gets its values cast;
        - a column added since (even one reusing a dropped column's name) is
          NULL, or its default, in the restored rows;
        - values of a column dropped since are not restored;
        - a nested column (struct, list, map) whose type or fields changed
          since is refused with ``ValueError``, because DuckDB casts structs
          by field name and would silently NULL a renamed field.

        The new partition spec and sort order apply to the restored rows.
        A table renamed since the snapshot cannot be rolled back: it is
        looked up by its current name at the snapshot, and ``ValueError`` is
        raised.  Every check runs before anything is deleted.  The rows at
        the snapshot are first copied into a connection-local temporary table
        (held in memory, spilling to DuckDB's ``temp_directory``), dropped
        afterwards.

        Args:
            snapshot_id: The snapshot ID to roll back to.

        Raises:
            TypeError: If ``snapshot_id`` is not an integer (``bool`` is
                rejected).
            ValueError: If the snapshot doesn't exist (or was expired), if
                the table did not exist at that snapshot under its current
                name (including a since-dropped table of the same name, or
                this table under an earlier name), or if the schema change
                since then cannot be mapped.
            DucklakeError: If a transaction is open on the catalog's
                connection, or if another commit lands between reading the
                column map and the start of the rollback's transaction on
                each of three attempts (nothing is changed).
        """
        import uuid
        from contextlib import suppress

        from pyducklake.catalog import quote_identifier
        from pyducklake.exceptions import DucklakeError
        from pyducklake.transaction import _connection_in_transaction  # pyright: ignore[reportPrivateUsage]

        snapshot_id = _rollback_snapshot_id(snapshot_id)
        conn = self._catalog.connection
        if _connection_in_transaction(conn):
            raise DucklakeError(
                "rollback_to_snapshot cannot run inside a transaction: a time-travel read inside a "
                "transaction sees that transaction's own uncommitted changes, so the target snapshot "
                "cannot be read reliably.  Commit or roll back the open transaction first."
            )

        fqn = self.fully_qualified_name
        at_target = f"{fqn} AT (VERSION => {snapshot_id})"
        copy = "temp.main." + quote_identifier(f"_pyducklake_rollback_{uuid.uuid4().hex}")
        for _ in range(_ROLLBACK_ATTEMPTS):
            # The map is read from the metadata tables before BEGIN: on a SQLite
            # backend, reading them inside the transaction locks out its COMMIT.
            map_head, current_names, target_names = self._rollback_column_map(snapshot_id)
            with join_or_begin_transaction(conn):
                # The first catalog read pins the transaction's snapshot.  If it
                # is still the one the map was read at, the map is valid for
                # every statement below; otherwise rebuild it and try again.
                if self._pinned_head_snapshot_id() != map_head:
                    continue
                if snapshot_id == map_head:
                    return
                into = ", ".join(quote_identifier(name) for name in current_names)
                select = ", ".join(quote_identifier(name) for name in target_names)
                # Bind the INSERT before anything is deleted (binder errors do
                # not abort a transaction).
                conn.execute(f"EXPLAIN INSERT INTO {fqn} ({into}) SELECT {select} FROM {at_target}")
                # The copy is taken before the DELETE: a time-travel read later
                # in the same transaction would see the DELETE.
                conn.execute(f"CREATE TEMP TABLE {copy} AS SELECT {select} FROM {at_target}")
                try:
                    conn.execute(f"DELETE FROM {fqn}")
                    conn.execute(f"INSERT INTO {fqn} ({into}) SELECT {select} FROM {copy}")
                except BaseException:
                    # An aborted transaction rejects the DROP; its ROLLBACK drops the copy.
                    with suppress(duckdb.Error):
                        conn.execute(f"DROP TABLE IF EXISTS {copy}")
                    raise
                conn.execute(f"DROP TABLE {copy}")
                return
        raise DucklakeError(
            f"Could not roll back {self.namespace}.{self.name}: the catalog changed concurrently "
            f"on each of {_ROLLBACK_ATTEMPTS} attempts; nothing was changed"
        )

    def _pinned_head_snapshot_id(self) -> int:
        """The snapshot the current DuckLake transaction reads, via DuckLake itself."""
        from pyducklake.catalog import escape_string_literal

        row = self._catalog.connection.execute(
            f"SELECT id FROM ducklake_current_snapshot('{escape_string_literal(self._catalog.name)}')"
        ).fetchall()
        return int(row[0][0])

    def _rollback_column_map(self, snapshot_id: int) -> tuple[int, list[str], list[str]]:
        """Validate a rollback target and map current columns to the target's.

        Returns ``(head, current_names, target_names)``: the catalog's latest
        snapshot id, read first, and the top-level columns present both at
        ``head`` and at ``snapshot_id``, matched by DuckLake column id, in
        current column order.  Reads committed metadata outside any
        transaction, one statement at a time; the caller checks that its
        transaction reads at ``head``, which also catches a commit between
        these statements.
        """
        from pyducklake.catalog import quote_identifier

        meta = quote_identifier(f"__ducklake_metadata_{self._catalog.name}")
        conn = self._catalog.connection
        n = snapshot_id
        head = int(conn.execute(f"SELECT max(snapshot_id) FROM {meta}.ducklake_snapshot").fetchall()[0][0])

        if not conn.execute(f"SELECT 1 FROM {meta}.ducklake_snapshot WHERE snapshot_id = ?", [n]).fetchall():
            raise ValueError(f"Snapshot {snapshot_id} does not exist (it may have been expired)")

        def alive(alias: str, at_target: bool) -> str:
            if at_target:
                return f"{alias}.begin_snapshot <= {n} AND ({alias}.end_snapshot IS NULL OR {alias}.end_snapshot > {n})"
            return f"{alias}.end_snapshot IS NULL"

        wanted = (_fold_identifier_case(self.namespace), _fold_identifier_case(self.name))

        def table_id(at_target: bool) -> int | None:
            # lower() folds every letter ASCII folding does, so it only narrows the rows;
            # the match itself is DuckDB's ASCII-only folding.
            rows: list[tuple[Any, ...]] = conn.execute(
                f"SELECT t.table_id, s.schema_name, t.table_name FROM {meta}.ducklake_table t "
                f"JOIN {meta}.ducklake_schema s ON t.schema_id = s.schema_id "
                f"WHERE lower(s.schema_name) = lower(?) AND lower(t.table_name) = lower(?) "
                f"AND {alive('s', at_target)} AND {alive('t', at_target)}",
                [self.namespace, self.name],
            ).fetchall()
            for row in rows:
                if (_fold_identifier_case(str(row[1])), _fold_identifier_case(str(row[2]))) == wanted:
                    return int(row[0])
            return None

        current_id = table_id(at_target=False)
        if current_id is None or table_id(at_target=True) != current_id:
            raise ValueError(f"Table {self.namespace}.{self.name} did not exist at snapshot {snapshot_id}")

        def columns(at_target: bool) -> tuple[_ColumnMap, list[int]]:
            rows: list[tuple[Any, ...]] = conn.execute(
                f"SELECT c.column_id, c.column_name, c.column_type, c.parent_column "
                f"FROM {meta}.ducklake_column c WHERE c.table_id = ? AND {alive('c', at_target)} "
                f"ORDER BY c.column_order",
                [current_id],
            ).fetchall()
            cols: _ColumnMap = {int(r[0]): (str(r[1]), str(r[2]), None if r[3] is None else int(r[3])) for r in rows}
            return cols, [int(r[0]) for r in rows if r[3] is None]

        def children_of(cols: _ColumnMap) -> dict[int, list[int]]:
            index: dict[int, list[int]] = {}
            for cid, (_, _, parent) in cols.items():
                if parent is not None:
                    index.setdefault(parent, []).append(cid)
            return index

        def subtree(
            cols: _ColumnMap, children: dict[int, list[int]], column_id: int
        ) -> set[tuple[int, str, str, int | None]]:
            found: set[tuple[int, str, str, int | None]] = set()
            pending = list(children.get(column_id, ()))
            while pending:
                cid = pending.pop()
                found.add((cid, *cols[cid]))
                pending.extend(children.get(cid, ()))
            return found

        now, now_top = columns(at_target=False)
        then, _ = columns(at_target=True)
        now_children_of, then_children_of = children_of(now), children_of(then)
        current_names: list[str] = []
        target_names: list[str] = []
        for cid in now_top:
            if cid not in then:
                continue
            name, column_type, _ = now[cid]
            now_children = subtree(now, now_children_of, cid)
            then_children = subtree(then, then_children_of, cid)
            if (now_children or then_children) and (now_children != then_children or column_type != then[cid][1]):
                raise ValueError(
                    f"Cannot roll back {self.namespace}.{self.name} to snapshot {snapshot_id}: "
                    f"nested column {name!r} changed since then"
                )
            current_names.append(name)
            target_names.append(then[cid][0])
        if not current_names:
            raise ValueError(
                f"Cannot roll back {self.namespace}.{self.name} to snapshot {snapshot_id}: "
                "none of its columns at that snapshot exists now"
            )
        return head, current_names, target_names

    def rollback_to_timestamp(self, timestamp: datetime) -> None:
        """Roll back the table to the state at a given timestamp.

        Finds the latest snapshot at or before the timestamp and rolls back to it.

        Args:
            timestamp: The point in time to roll back to.

        Raises:
            ValueError: If no snapshot exists at or before the timestamp.
        """
        snapshots = self.snapshots()
        # Normalize timestamp once to avoid mutating across iterations
        ts = timestamp
        candidate: Snapshot | None = None
        for snap in snapshots:
            snap_ts = snap.timestamp
            # Make both offset-aware or both naive for comparison
            if ts.tzinfo is not None and snap_ts.tzinfo is None:
                snap_ts = snap_ts.replace(tzinfo=ts.tzinfo)
            elif ts.tzinfo is None and snap_ts.tzinfo is not None:
                ts = ts.replace(tzinfo=snap_ts.tzinfo)
            if snap_ts <= ts:
                candidate = snap
        if candidate is None:
            raise ValueError(f"No snapshot exists at or before {timestamp}")
        self.rollback_to_snapshot(candidate.snapshot_id)

    # -- Scan ------------------------------------------------------------------

    def scan(
        self,
        row_filter: BooleanExpression | str = AlwaysTrue(),
        selected_fields: tuple[str, ...] = ("*",),
        snapshot_id: int | None = None,
        limit: int | None = None,
    ) -> DataScan:
        """Create a scan on this table.

        Examples:

        ```pycon
        >>> import tempfile, os, pyarrow as pa
        >>> from pyducklake import Catalog, Schema, required, optional, IntegerType, StringType
        >>> tmp = tempfile.mkdtemp()
        >>> cat = Catalog("t", os.path.join(tmp, "m.duckdb"), data_path=os.path.join(tmp, "d"))
        >>> table = cat.create_table("users", Schema.of(
        ...     required("id", IntegerType()), optional("name", StringType()),
        ... ))
        >>> table.append(pa.table({"id": [1, 2, 3], "name": ["alice", "bob", "carol"]}))
        >>> table.scan().count()
        3
        >>> table.scan().select("name").to_arrow().column("name").to_pylist()
        ['alice', 'bob', 'carol']
        >>> table.scan('"id" > 1').count()
        2

        ```
        """
        from pyducklake.scan import DataScan, RawSQL

        if isinstance(row_filter, str):
            actual_filter: BooleanExpression = RawSQL(row_filter)
        else:
            actual_filter = row_filter

        return DataScan(
            table=self,
            row_filter=actual_filter,
            selected_fields=selected_fields,
            snapshot_id=snapshot_id,
            limit=limit,
        )

    # -- Add Files -------------------------------------------------------------

    def add_files(
        self,
        file_paths: list[str] | str,
        *,
        allow_missing: bool = False,
        ignore_extra_columns: bool = False,
    ) -> None:
        """Register external Parquet files with this table.

        Args:
            file_paths: Path(s) to Parquet files to register.
            allow_missing: If True, columns present in the table but
                missing from the file are filled with their initial
                default value.
            ignore_extra_columns: If True, extra columns in the file
                that aren't in the table are silently ignored.

        The files must be valid Parquet files with a compatible schema.
        """
        from pyducklake.catalog import escape_string_literal

        if isinstance(file_paths, str):
            file_paths = [file_paths]

        catalog_name = self._catalog.name
        namespace = self._identifier[0]
        table_name = self._identifier[1]

        opts = ""
        if namespace != "main":
            opts += f", schema := '{escape_string_literal(namespace)}'"
        if allow_missing:
            opts += ", allow_missing := true"
        if ignore_extra_columns:
            opts += ", ignore_extra_columns := true"

        esc_cat = escape_string_literal(catalog_name)
        esc_tbl = escape_string_literal(table_name)
        for path in file_paths:
            esc_path = escape_string_literal(path)
            self._catalog.connection.execute(
                f"CALL ducklake_add_data_files('{esc_cat}', '{esc_tbl}', '{esc_path}'{opts})"
            )

    # -- Write -----------------------------------------------------------------

    @staticmethod
    def _to_arrow_table(df: ArrowCompatible) -> pa.Table:
        """Convert input to pyarrow.Table, supporting the Arrow PyCapsule interface.

        Accepts ``pyarrow.Table`` directly, or any object implementing
        ``__arrow_c_stream__`` (e.g. Polars DataFrame, nanoarrow array,
        arro3 table).
        """
        if isinstance(df, pa.Table):
            return df
        if hasattr(df, "__arrow_c_stream__"):
            return pa.RecordBatchReader.from_stream(df).read_all()
        raise TypeError(f"Expected pyarrow.Table or object implementing __arrow_c_stream__, got {type(df).__name__}")

    def _sort_order_clause(self) -> str | None:
        """Return an ORDER BY clause if the table has a sort order, else None."""
        sort = self.sort_order
        if sort.is_unsorted:
            return None
        return ", ".join(f.to_sql() for f in sort.fields)

    def _insert_sql(self, source: str, schema: pa.Schema) -> str:
        """Bind the Arrow schema before DuckDB can rename duplicate source columns."""
        from pyducklake.catalog import quote_identifier

        columns = self._resolve_source_columns(list(schema.names), list(self._live_column_types()), upsert=False)
        targets = ", ".join(quote_identifier(col) for col in columns.values())
        projection = ", ".join(quote_identifier(col) for col in columns)
        sql = f"INSERT INTO {self.fully_qualified_name} ({targets}) SELECT {projection} FROM {source}"
        order = self._sort_order_clause()
        return f"{sql} ORDER BY {order}" if order else sql

    def append(self, df: ArrowCompatible) -> None:
        """Append data to the table.

        Accepts ``pyarrow.Table`` or any object implementing the Arrow
        PyCapsule interface (``__arrow_c_stream__``).

        Supply each table column exactly once, in any order. Names match
        ignoring ASCII case. If the table has a sort order, data is sorted
        before insertion.

        Examples:

        ```pycon
        >>> import tempfile, os, pyarrow as pa
        >>> from pyducklake import Catalog, Schema, required, IntegerType
        >>> tmp = tempfile.mkdtemp()
        >>> cat = Catalog("t", os.path.join(tmp, "m.duckdb"), data_path=os.path.join(tmp, "d"))
        >>> table = cat.create_table("nums", Schema.of(required("n", IntegerType())))
        >>> table.append(pa.table({"n": [1, 2, 3]}))
        >>> table.append(pa.table({"n": [4, 5]}))
        >>> table.scan().count()
        5

        ```
        """
        arrow_table = self._to_arrow_table(df)
        insert_sql = self._insert_sql("_pyducklake_tmp_append", arrow_table.schema)
        conn = self._catalog.connection
        conn.register("_pyducklake_tmp_append", arrow_table)
        profile_session = None
        append_succeeded = False
        try:
            profile_session = self._catalog.append_profiler.start(conn)
            conn.execute(insert_sql)
            append_succeeded = True
        finally:
            if profile_session is not None and append_succeeded:
                self._catalog.append_profiler.capture(
                    conn,
                    catalog=self._catalog.name,
                    table=f"{self.namespace}.{self.name}",
                )
            if profile_session is not None:
                self._catalog.append_profiler.stop(conn, session=profile_session)
            conn.unregister("_pyducklake_tmp_append")

    def append_batches(
        self,
        batches: pa.RecordBatchReader | Iterator[pa.RecordBatch],
        *,
        schema: pa.Schema | None = None,
    ) -> None:
        """Append data from a stream of record batches.

        Memory-efficient alternative to :meth:`append` — processes batches
        without materializing the full dataset in memory. The reader's schema
        must match the table columns by name as in :meth:`append`.

        Args:
            batches: RecordBatchReader or iterator of RecordBatch.
            schema: Required if passing an iterator (not needed for RecordBatchReader).
        """
        if isinstance(batches, pa.RecordBatchReader):
            reader = batches
        else:
            if schema is None:
                raise ValueError("schema is required when passing an iterator of RecordBatch")
            reader = pa.RecordBatchReader.from_batches(schema, batches)

        insert_sql = self._insert_sql("_pyducklake_tmp_batches", reader.schema)
        conn = self._catalog.connection
        conn.register("_pyducklake_tmp_batches", reader)
        try:
            conn.execute(insert_sql)
        finally:
            conn.unregister("_pyducklake_tmp_batches")

    def overwrite(
        self,
        df: ArrowCompatible,
        overwrite_filter: BooleanExpression | str = AlwaysTrue(),
    ) -> None:
        """Overwrite data matching the filter, then insert new data.

        Accepts ``pyarrow.Table`` or any object implementing the Arrow
        PyCapsule interface (``__arrow_c_stream__``).

        If overwrite_filter is AlwaysTrue or not provided, truncates and inserts.
        Otherwise, deletes matching rows then inserts. Source columns must
        match the table columns by name as in :meth:`append`.

        Atomic: outside a transaction, the DELETE and INSERT run in one
        transaction of their own (one snapshot; none when nothing is deleted
        and the source is empty), so the table ends with the new contents or,
        if either fails, as it was; the error is re-raised.
        One exception: if the COMMIT itself fails against a remote metadata
        backend, whether it took effect can be unknown.  Because the DELETE
        and INSERT commit together, a concurrent writer that commits to the
        table in between makes overwrite raise a transaction conflict.  An
        error from unregistering the source after a successful commit is
        raised too, with the new contents already saved.

        Inside an open transaction (a :class:`Transaction` or a raw
        ``BEGIN``), overwrite joins it and leaves commit and rollback to the
        caller.  If overwrite raises there, roll the transaction back; do not
        commit it.

        The INSERT is bound (``EXPLAIN``) before the DELETE runs, so a source
        whose columns do not fit the table fails without deleting anything,
        in either case.
        """
        arrow_table = self._to_arrow_table(df)
        insert_sql = self._insert_sql("_pyducklake_tmp_overwrite", arrow_table.schema)
        conn = self._catalog.connection
        conn.register("_pyducklake_tmp_overwrite", arrow_table)
        try:
            if isinstance(overwrite_filter, str):
                where: str | None = overwrite_filter
            elif overwrite_filter == AlwaysTrue():
                where = None
            else:
                where = overwrite_filter.to_sql()

            fqn = self.fully_qualified_name
            # Binder errors do not abort an enclosing transaction, so one raised
            # by the INSERT after the DELETE would let a caller commit the DELETE
            # alone.  EXPLAIN binds the INSERT without running it.
            conn.execute(f"EXPLAIN {insert_sql}")
            with join_or_begin_transaction(conn):
                if where:
                    conn.execute(f"DELETE FROM {fqn} WHERE {where}")
                else:
                    conn.execute(f"DELETE FROM {fqn}")
                conn.execute(insert_sql)
        except BaseException as exc:
            try:
                conn.unregister("_pyducklake_tmp_overwrite")
            except Exception as unregister_exc:
                exc.add_note(f"Unregistering the source view also failed: {unregister_exc!r}")
            raise
        conn.unregister("_pyducklake_tmp_overwrite")

    # -- Delete ----------------------------------------------------------------

    def delete(self, delete_filter: BooleanExpression | str) -> None:
        """Delete rows matching the filter.

        Args:
            delete_filter: Rows matching this filter are deleted.
        """
        if isinstance(delete_filter, str):
            filter_sql = delete_filter
        elif delete_filter == AlwaysFalse():
            return
        elif delete_filter == AlwaysTrue():
            filter_sql = None
        else:
            filter_sql = delete_filter.to_sql()

        fqn = self.fully_qualified_name
        if filter_sql is None:
            self._catalog.connection.execute(f"DELETE FROM {fqn}")
        else:
            self._catalog.connection.execute(f"DELETE FROM {fqn} WHERE {filter_sql}")

    # -- Upsert ----------------------------------------------------------------

    def upsert(
        self,
        df: ArrowCompatible,
        join_cols: tuple[str, ...] | list[str],
    ) -> UpsertResult:
        """Upsert data: update existing rows matching on join_cols, insert new rows.

        Accepts ``pyarrow.Table`` or any object implementing the Arrow
        PyCapsule interface (``__arrow_c_stream__``).

        Uses DuckDB's MERGE statement. Source values are first cast to the
        table's column types, as an INSERT would cast them, and rows match when
        every join column is equal (``=``) as the table's type: the strings
        ``"1"`` and ``"01"`` are the same INTEGER key, and UUID strings that
        differ only in case are the same UUID. A value that cannot be cast
        raises DuckDB's conversion error before anything is written.

        Source columns and ``join_cols`` are matched to table columns by name,
        ignoring ASCII case as DuckDB identifiers do, so column order does not
        matter. The source must have exactly the table's columns: a missing or
        extra column, or an empty, unknown or duplicate join column, raises
        ``ValueError`` before anything is written.

        Each source row must have a distinct, non-NULL join key after the cast;
        otherwise ``ValueError`` is raised before anything is written. Duplicate
        keys would leave it undefined which source row wins, and a NULL key
        never equals anything, so such a row would be inserted again on every
        upsert. A NaN in a pandas float key column arrives as NULL and is
        rejected. Duplicates are found by exact equality of the cast values:
        with a non-default ``default_collation`` (for example ``nocase``),
        string keys that are equal only under the collation are not detected,
        though the MERGE matches them. Target rows are not checked: a source key
        that matches several target rows updates all of them, and target rows
        with a NULL key are never matched.

        upsert does not open a transaction: inside a caller's transaction it
        runs in it, otherwise its statements autocommit. See
        :class:`UpsertResult` for the counts and when they are exact.
        """
        from pyducklake.catalog import quote_identifier

        arrow_table = self._to_arrow_table(df)
        conn = self._catalog.connection
        fqn = self.fully_qualified_name

        source_cols: list[str] = list(arrow_table.schema.names)
        table_types = self._live_column_types()
        source_to_table, key_cols = self._resolve_upsert_columns(source_cols, join_cols, list(table_types))
        key_set = set(key_cols)
        quoted = {t: quote_identifier(t) for t in source_to_table.values()}

        # Every step reads the source cast to the table's column types and named
        # as the table names them, so the key checks compare exactly the values
        # the MERGE compares: "01" and "1" are one INTEGER key, and two UUID
        # strings differing only in case are one UUID.
        projection = ", ".join(
            f"CAST(source.{quote_identifier(s)} AS {table_types[t]}) AS {quoted[t]}" for s, t in source_to_table.items()
        )
        source_sql = f"(SELECT {projection} FROM _pyducklake_tmp_upsert AS source)"

        conn.register("_pyducklake_tmp_upsert", arrow_table)
        try:
            self._reject_ambiguous_upsert_keys(conn, source_sql, key_cols)

            on_clause = " AND ".join(f"target.{quoted[col]} = source.{quoted[col]}" for col in key_cols)
            update_set = ", ".join(f"{q} = source.{q}" for t, q in quoted.items() if t not in key_set)

            # Explicit target column list: without it DuckDB maps INSERT values
            # onto the table positionally (#114).
            target_list = ", ".join(quoted.values())
            insert_values = ", ".join(f"source.{q}" for q in quoted.values())

            merge_sql = f"MERGE INTO {fqn} AS target USING {source_sql} AS source ON {on_clause}"
            if update_set:
                merge_sql += f" WHEN MATCHED THEN UPDATE SET {update_set}"
            merge_sql += f" WHEN NOT MATCHED THEN INSERT ({target_list}) VALUES ({insert_values})"

            # MERGE returns one count covering both actions, and DuckLake does
            # not support MERGE ... RETURNING. An update is a delete plus an
            # insert, so the net change in the table's row count is the number
            # of rows inserted. count(*) on a committed DuckLake table is
            # answered from metadata; with uncommitted writes to the table in
            # the caller's transaction it scans.
            count_sql = f"SELECT count(*) FROM {fqn}"
            # The three statements should share one transaction so they read the
            # same snapshot; outside a caller's transaction they autocommit one
            # by one. Wrap them in the shared transaction helper once it is on
            # main.
            count_before = _fetch_int(conn, count_sql)
            rows_merged = _fetch_int(conn, merge_sql)
            count_after = _fetch_int(conn, count_sql)
        finally:
            conn.unregister("_pyducklake_tmp_upsert")

        rows_inserted = count_after - count_before
        # Without WHEN MATCHED, matched rows take no action and are not in rows_merged.
        return UpsertResult(rows_updated=rows_merged - rows_inserted, rows_inserted=rows_inserted)

    @staticmethod
    def _reject_ambiguous_upsert_keys(conn: duckdb.DuckDBPyConnection, source: str, key_cols: list[str]) -> None:
        """Raise ValueError if any source row has a NULL join column or shares its join key with another row.

        ``source`` is the SQL for the source already cast to the table's types,
        with columns named as in the table. Duplicates are found with GROUP BY,
        which for non-NULL values of one type groups exactly as ``=`` compares
        (NaN equals NaN, -0.0 equals 0.0). A self-join on ``=`` would push a
        join filter into the Arrow scan, which pyarrow cannot evaluate on
        ``string_view`` columns. A source value that cannot be cast to the
        table's type raises DuckDB's conversion error here, before any write.
        """
        from pyducklake.catalog import quote_identifier

        source_keys = [quote_identifier(col) for col in key_cols]
        null_counts = conn.execute(
            "SELECT " + ", ".join(f"count_if({src} IS NULL)" for src in source_keys) + f" FROM {source}"
        ).fetchone()
        if null_counts is None:
            raise RuntimeError("NULL-key check returned no row")
        null_cols = [col for col, n in zip(key_cols, null_counts, strict=True) if n]
        if null_cols:
            raise ValueError(
                f"upsert source has NULL in join columns {null_cols}: "
                "a NULL key matches no row, so the row would be inserted on every upsert"
            )

        duplicates: list[tuple[Any, ...]] = conn.execute(
            f"SELECT {', '.join(source_keys)} FROM {source} GROUP BY ALL HAVING count(*) > 1 ORDER BY ALL LIMIT 5"
        ).fetchall()
        if duplicates:
            shown = ", ".join("(" + ", ".join(repr(v) for v in key) + ")" for key in duplicates)
            raise ValueError(
                f"upsert source has duplicate join keys on {key_cols}, so the winning row is ambiguous; "
                f"duplicated keys (up to 5): {shown}"
            )

    def _resolve_source_columns(self, source_cols: list[str], table_cols: list[str], *, upsert: bool) -> dict[str, str]:
        """Match each source column to its live table name, in table order."""
        # Preserve the error types callers get for a mismatched source schema.
        operation = "upsert" if upsert else "insert"
        error = ValueError if upsert else duckdb.BinderException
        source_by_key: dict[str, str] = {}
        duplicates: list[str] = []
        for col in source_cols:
            key = _fold_identifier_case(col)
            if key in source_by_key:
                duplicates.append(col)
            else:
                source_by_key[key] = col
        if duplicates:
            raise error(f"{operation} source has duplicate columns (ignoring ASCII case): {duplicates}")

        table_by_key = {_fold_identifier_case(col): col for col in table_cols}
        missing = [col for col in table_cols if _fold_identifier_case(col) not in source_by_key]
        extra = [col for col in source_cols if _fold_identifier_case(col) not in table_by_key]
        if missing or extra:
            raise error(
                f"{operation} source columns must match the columns of {self.fully_qualified_name}: "
                f"missing from source: {missing}; not in table: {extra}"
            )
        return {source_by_key[_fold_identifier_case(col)]: col for col in table_cols}

    def _resolve_upsert_columns(
        self, source_cols: list[str], join_cols: tuple[str, ...] | list[str], table_cols: list[str]
    ) -> tuple[dict[str, str], list[str]]:
        """Resolve source columns and non-empty, distinct join columns to live table names."""
        fqn = self.fully_qualified_name
        if not join_cols:
            raise ValueError("join_cols must not be empty")
        source_to_table = self._resolve_source_columns(source_cols, table_cols, upsert=True)
        table_by_key = {_fold_identifier_case(col): col for col in table_cols}
        unknown_keys = [col for col in join_cols if _fold_identifier_case(col) not in table_by_key]
        if unknown_keys:
            raise ValueError(f"join_cols not in table {fqn}: {unknown_keys}")
        key_cols: list[str] = []
        duplicate_keys: list[str] = []
        for col in join_cols:
            table_col = table_by_key[_fold_identifier_case(col)]
            if table_col in key_cols:
                duplicate_keys.append(col)
            else:
                key_cols.append(table_col)
        if duplicate_keys:
            raise ValueError(f"duplicate join_cols (ignoring ASCII case): {duplicate_keys}")

        return source_to_table, key_cols

    def _live_column_types(self) -> dict[str, str]:
        """Current column names mapped to DuckDB type strings, in table order, read from the catalog.

        The type strings are as DuckDB reports them and can be used verbatim in
        a CAST (checked for nested, decimal, timestamp, VARIANT and GEOMETRY
        types). Raises NoSuchTableError if the table no longer exists under
        this name.
        """
        wanted = tuple(_fold_identifier_case(part) for part in (self._catalog.name, self.namespace, self.name))
        # SQL lower() folds Unicode too, so it only narrows the rows; the ASCII-only match is done here.
        rows: list[tuple[str, str, str, str, str]] = self._catalog.connection.execute(
            "SELECT table_catalog, table_schema, table_name, column_name, data_type "
            "FROM information_schema.columns "
            "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
            "AND lower(table_name) = lower(?) "
            "ORDER BY ordinal_position",
            [self._catalog.name, self.namespace, self.name],
        ).fetchall()
        columns = {row[3]: row[4] for row in rows if tuple(_fold_identifier_case(part) for part in row[:3]) == wanted}
        if not columns:
            raise NoSuchTableError(f"Table does not exist: {self.namespace}.{self.name}")
        return columns

    # -- Partitioning ----------------------------------------------------------

    @property
    def spec(self) -> PartitionSpec:
        """Current partition spec. Returns UNPARTITIONED if not partitioned."""
        from pyducklake.catalog import escape_string_literal
        from pyducklake.partitioning import (
            DAY,
            HOUR,
            IDENTITY,
            MONTH,
            UNPARTITIONED,
            YEAR,
            PartitionField,
            PartitionSpec,
        )

        catalog_name = self._catalog.name
        meta_schema = f"__ducklake_metadata_{catalog_name}"
        try:
            rows: list[tuple[Any, ...]] = self._catalog.fetchall(
                f"SELECT c.column_name, pc.transform "
                f'FROM "{meta_schema}".ducklake_partition_column pc '
                f'JOIN "{meta_schema}".ducklake_partition_info pi '
                f"ON pc.partition_id = pi.partition_id "
                f"AND pc.table_id = pi.table_id "
                f'JOIN "{meta_schema}".ducklake_table t '
                f"ON pi.table_id = t.table_id "
                f'JOIN "{meta_schema}".ducklake_schema s '
                f"ON t.schema_id = s.schema_id "
                f'JOIN "{meta_schema}".ducklake_column c '
                f"ON pc.column_id = c.column_id "
                f"AND pc.table_id = c.table_id "
                f"WHERE t.table_name = '{escape_string_literal(self._identifier[1])}' "
                f"AND s.schema_name = '{escape_string_literal(self._identifier[0])}' "
                f"AND pi.end_snapshot IS NULL "
                f"ORDER BY pc.partition_key_index"
            )
        except (duckdb.CatalogException, duckdb.BinderException):
            return UNPARTITIONED

        if not rows:
            return UNPARTITIONED

        _transform_map = {
            "identity": IDENTITY,
            "year": YEAR,
            "month": MONTH,
            "day": DAY,
            "hour": HOUR,
        }

        fields: list[PartitionField] = []
        for col_name, transform_name in rows:
            transform = _transform_map.get(str(transform_name).lower(), IDENTITY)
            fields.append(PartitionField(source_column=str(col_name), transform=transform))

        return PartitionSpec(*fields)

    def update_spec(self) -> UpdateSpec:
        """Begin partition spec evolution. Returns an UpdateSpec builder.

        The builder's fields replace the current spec on commit.
        """
        from pyducklake.partitioning import UpdateSpec

        return UpdateSpec(self)

    # -- Sorting ---------------------------------------------------------------

    @property
    def sort_order(self) -> SortOrder:
        """Current sort order. Returns UNSORTED if not sorted."""
        if self._sort_order_cache is not None:
            return self._sort_order_cache

        result = self._fetch_sort_order()
        self._sort_order_cache = result
        return result

    def _fetch_sort_order(self) -> SortOrder:
        """Query DuckLake metadata for the current sort order."""
        from pyducklake.catalog import escape_string_literal
        from pyducklake.sorting import (
            UNSORTED,
            NullOrder,
            SortDirection,
            SortField,
            SortOrder,
        )

        catalog_name = self._catalog.name
        meta_schema = f"__ducklake_metadata_{catalog_name}"
        try:
            rows: list[tuple[Any, ...]] = self._catalog.fetchall(
                f"SELECT se.expression, se.sort_direction, se.null_order "
                f'FROM "{meta_schema}".ducklake_sort_expression se '
                f'JOIN "{meta_schema}".ducklake_sort_info si '
                f"ON se.sort_id = si.sort_id "
                f"AND se.table_id = si.table_id "
                f'JOIN "{meta_schema}".ducklake_table t '
                f"ON si.table_id = t.table_id "
                f'JOIN "{meta_schema}".ducklake_schema s '
                f"ON t.schema_id = s.schema_id "
                f"WHERE t.table_name = '{escape_string_literal(self._identifier[1])}' "
                f"AND s.schema_name = '{escape_string_literal(self._identifier[0])}' "
                f"AND si.end_snapshot IS NULL "
                f"ORDER BY se.sort_key_index"
            )
        except (duckdb.CatalogException, duckdb.BinderException):
            return UNSORTED

        if not rows:
            return UNSORTED

        fields: list[SortField] = []
        for expr, sort_dir, null_ord in rows:
            # expression is a quoted identifier like '"name"' — strip quotes
            col_name = str(expr).strip('"')
            direction = SortDirection.DESC if str(sort_dir).upper() == "DESC" else SortDirection.ASC
            null_order = NullOrder.NULLS_FIRST if "FIRST" in str(null_ord).upper() else NullOrder.NULLS_LAST
            fields.append(
                SortField(
                    source_column=col_name,
                    direction=direction,
                    null_order=null_order,
                )
            )

        return SortOrder(fields=tuple(fields))

    def update_sort_order(self) -> UpdateSortOrder:
        """Begin sort order evolution. Returns an UpdateSortOrder builder.

        The builder's fields replace the current sort order on commit.
        """
        from pyducklake.sorting import UpdateSortOrder

        return UpdateSortOrder(self)

    # -- Arrow Dataset ---------------------------------------------------------

    def to_arrow_dataset(self, *, snapshot_id: int | None = None) -> ds.Dataset:
        """Return this table as a PyArrow Dataset.

        Enables interop with engines that consume the PyArrow dataset API
        (DuckDB, Polars, DataFusion, Dask, etc.).

        The full result is read into memory when this method is called;
        memory use is proportional to the table (or snapshot) size. The
        returned dataset is an in-memory dataset: it can be scanned any number
        of times and later writes to the table do not change it. For tables
        that do not fit in memory, use ``scan().to_arrow_batch_reader()``,
        which returns the result in batches in a single pass.

        Args:
            snapshot_id: Optional snapshot for time travel.

        Returns:
            A pyarrow.dataset.Dataset over this table's data, materialized
            in memory.
        """
        import pyarrow.dataset as ds

        scan = self.scan(snapshot_id=snapshot_id)
        return ds.dataset(scan.to_arrow())  # pyright: ignore[reportUnknownMemberType]

    # -- Inspect ---------------------------------------------------------------

    def inspect(self) -> InspectTable:
        """Return an :class:`InspectTable` for metadata introspection."""
        from pyducklake.inspect import InspectTable

        return InspectTable(self)

    # -- Maintenance -----------------------------------------------------------

    def maintenance(self) -> MaintenanceTable:
        """Get maintenance operations for this table."""
        from pyducklake.maintenance import MaintenanceTable

        return MaintenanceTable(self)

    # -- CDC (Change Data Capture) ---------------------------------------------

    def table_changes(
        self,
        start_snapshot: int | None = None,
        end_snapshot: int | None = None,
        *,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        columns: tuple[str, ...] | list[str] | None = None,
        filter_expr: str | None = None,
    ) -> ChangeSet:
        """Query all changes between two snapshots or timestamps.

        Returns a ChangeSet with inserts, deletes, and update pre/post images.
        """
        from pyducklake.cdc import ChangeSet

        return ChangeSet(
            self._cdc_query(
                "ducklake_table_changes",
                start_snapshot,
                end_snapshot,
                start_time=start_time,
                end_time=end_time,
                columns=columns,
                filter_expr=filter_expr,
                meta_cols=("snapshot_id", "rowid", "change_type"),
            ),
            change_type_col="change_type",
        )

    def table_insertions(
        self,
        start_snapshot: int | None = None,
        end_snapshot: int | None = None,
        *,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        columns: tuple[str, ...] | list[str] | None = None,
        filter_expr: str | None = None,
    ) -> ChangeSet:
        """Query inserted rows between two snapshots or timestamps."""
        from pyducklake.cdc import ChangeSet

        return ChangeSet(
            self._cdc_query(
                "ducklake_table_insertions",
                start_snapshot,
                end_snapshot,
                start_time=start_time,
                end_time=end_time,
                columns=columns,
                filter_expr=filter_expr,
                meta_cols=(),
            ),
            change_type_col=None,
        )

    def table_deletions(
        self,
        start_snapshot: int | None = None,
        end_snapshot: int | None = None,
        *,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        columns: tuple[str, ...] | list[str] | None = None,
        filter_expr: str | None = None,
    ) -> ChangeSet:
        """Query deleted rows between two snapshots or timestamps."""
        from pyducklake.cdc import ChangeSet

        return ChangeSet(
            self._cdc_query(
                "ducklake_table_deletions",
                start_snapshot,
                end_snapshot,
                start_time=start_time,
                end_time=end_time,
                columns=columns,
                filter_expr=filter_expr,
                meta_cols=(),
            ),
            change_type_col=None,
        )

    @staticmethod
    def _cdc_snapshot_id(name: str, value: object) -> int | None:
        """Convert an integer-like snapshot id to a plain ``int``.

        The result is interpolated into the CDC SQL, so it must be an exact ``int``:
        an ``int`` subclass could override ``__format__`` and control the SQL text.
        """
        if value is None:
            return None
        if isinstance(value, bool) or _is_numpy_bool(value) or not isinstance(value, SupportsIndex):
            raise TypeError(f"{name} must be an int snapshot id, got {type(value).__name__}")
        try:
            return int(operator.index(value))
        except TypeError:  # e.g. an __index__ that refuses
            raise TypeError(f"{name} must be an int snapshot id, got {type(value).__name__}") from None

    @staticmethod
    def _cdc_timestamp(name: str, value: object) -> datetime | None:
        """Rebuild a datetime as an exact ``datetime``.

        The result is rendered into the CDC SQL, so a subclass must not reach it:
        an overridden ``isoformat`` could control the SQL text.
        """
        if value is None:
            return None
        if not isinstance(value, datetime):
            raise TypeError(f"{name} must be a datetime, got {type(value).__name__}")
        return datetime(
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

    @staticmethod
    def _validate_cdc_bounds(
        start_snapshot: int | None,
        end_snapshot: int | None,
        start_time: datetime | None,
        end_time: datetime | None,
    ) -> _CdcSnapshotBounds | _CdcTimeBounds:
        """Validate CDC bound arguments and return them converted for the SQL builder."""
        snap_start = Table._cdc_snapshot_id("start_snapshot", start_snapshot)
        snap_end = Table._cdc_snapshot_id("end_snapshot", end_snapshot)
        time_start = Table._cdc_timestamp("start_time", start_time)
        time_end = Table._cdc_timestamp("end_time", end_time)

        has_snapshot = snap_start is not None or snap_end is not None
        has_time = time_start is not None or time_end is not None

        if has_snapshot and has_time:
            raise ValueError(
                "Cannot mix snapshot and timestamp bounds. "
                "Use either (start_snapshot, end_snapshot) or (start_time, end_time)."
            )

        if not has_snapshot and not has_time:
            raise ValueError("Must provide either (start_snapshot, end_snapshot) or (start_time, end_time).")

        if has_time:
            if time_start is None:
                raise ValueError("start_time is required when using timestamp bounds.")
            return _CdcTimeBounds(time_start, time_end)
        else:
            if snap_start is None:
                raise ValueError("start_snapshot is required when using snapshot bounds.")
            return _CdcSnapshotBounds(snap_start, snap_end)

    def _cdc_query(
        self,
        func_name: str,
        start_snapshot: int | None,
        end_snapshot: int | None,
        *,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        columns: tuple[str, ...] | list[str] | None = None,
        filter_expr: str | None = None,
        meta_cols: tuple[str, ...] = (),
    ) -> pa.Table:
        """Execute a CDC function and return the result as an Arrow table."""
        bounds = self._validate_cdc_bounds(start_snapshot, end_snapshot, start_time, end_time)

        catalog_name = self._catalog.name
        namespace = self._identifier[0]
        table_name = self._identifier[1]

        # Build bound arguments
        if isinstance(bounds, _CdcTimeBounds):
            # DuckLake takes TIMESTAMPTZ bounds. Casting to TIMESTAMP first drops the offset.
            start_arg = f"{format_timestamp_literal(bounds.start)}::TIMESTAMPTZ"
            if bounds.end is not None:
                end_arg = f"{format_timestamp_literal(bounds.end)}::TIMESTAMPTZ"
            else:
                # ducklake_table_changes binds bare CURRENT_TIMESTAMP as a column reference.
                end_arg = "now()"
        else:
            start_arg = f"{bounds.start}::BIGINT"
            if bounds.end is not None:
                end_arg = f"{bounds.end}::BIGINT"
            else:
                snap = self.current_snapshot()
                resolved_end = snap.snapshot_id if snap is not None else bounds.start
                end_arg = f"{resolved_end}::BIGINT"

        # Build column list
        if columns is not None:
            col_list = ", ".join([f'"{c}"' for c in meta_cols] + [f'"{c}"' for c in columns])
        else:
            col_list = "*"

        from pyducklake.catalog import escape_string_literal

        esc_cat = escape_string_literal(catalog_name)
        esc_ns = escape_string_literal(namespace)
        esc_tbl = escape_string_literal(table_name)
        sql = f"SELECT {col_list} FROM {func_name}('{esc_cat}', '{esc_ns}', '{esc_tbl}', {start_arg}, {end_arg})"

        if filter_expr is not None:
            sql += f" WHERE {filter_expr}"

        result: pa.Table = self._catalog.connection.sql(sql).to_arrow_table()
        return result

    # -- Schema Evolution ------------------------------------------------------

    def update_schema(self) -> UpdateSchema:
        """Begin schema evolution. Returns an UpdateSchema builder."""
        from pyducklake.schema_evolution import UpdateSchema

        return UpdateSchema(self)

    def __repr__(self) -> str:
        return f"Table(identifier={self._identifier!r}, schema={self._schema!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Table):
            return NotImplemented
        return self._identifier == other._identifier and self._catalog.name == other._catalog.name
