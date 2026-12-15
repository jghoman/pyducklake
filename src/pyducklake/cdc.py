"""ChangeSet: result wrapper for CDC queries."""

# pyright: reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false
# pyright: reportUnknownArgumentType=false

from __future__ import annotations

import importlib.util
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

__all__ = ["ChangeSet"]

# Columns that identify one update: the committing snapshot and the updated row.
_PAIR_KEY = ("snapshot_id", "rowid")


def _fmt_key(key: tuple[Any, Any]) -> str:
    return f"snapshot_id={key[0]}, rowid={key[1]}"


class ChangeSet:
    """Result of a CDC query with helpers for analyzing changes."""

    def __init__(
        self,
        arrow_table: pa.Table,
        change_type_col: str | None = "change_type",
    ) -> None:
        self._table = arrow_table
        self._change_type_col = change_type_col

    # -- Accessors -------------------------------------------------------------

    def to_arrow(self) -> pa.Table:
        """Return the raw Arrow table."""
        return self._table

    def to_pandas(self) -> Any:
        """Return as pandas DataFrame.

        Requires pandas to be installed separately.
        """
        if importlib.util.find_spec("pandas") is None:
            raise ImportError("pandas is required for to_pandas(). Install it with: pip install pandas")
        return self._table.to_pandas()

    @property
    def num_rows(self) -> int:
        """Number of rows in the result."""
        result: int = self._table.num_rows
        return result

    @property
    def column_names(self) -> list[str]:
        """Column names in the result."""
        result: list[str] = self._table.column_names
        return result

    # -- Change type filtering -------------------------------------------------

    def _require_change_type(self) -> str:
        if self._change_type_col is None:
            raise ValueError(
                "This ChangeSet has no change_type column. "
                "Change type filtering is only available on table_changes() results."
            )
        return self._change_type_col

    def _filter_by_type(self, change_type: str) -> pa.Table:
        col = self._require_change_type()
        mask = pc.equal(self._table.column(col), pa.scalar(change_type))
        return self._table.filter(mask)

    def inserts(self) -> pa.Table:
        """Return only inserted rows (change_type = 'insert')."""
        return self._filter_by_type("insert")

    def deletes(self) -> pa.Table:
        """Return only deleted rows (change_type = 'delete')."""
        return self._filter_by_type("delete")

    def update_preimages(self) -> pa.Table:
        """Return pre-update row images (change_type = 'update_preimage')."""
        return self._filter_by_type("update_preimage")

    def update_postimages(self) -> pa.Table:
        """Return post-update row images (change_type = 'update_postimage')."""
        return self._filter_by_type("update_postimage")

    def updates(self) -> list[tuple[dict[str, Any], dict[str, Any]]]:
        """Return one ``(old_row, new_row)`` pair per complete update in the ChangeSet.

        DuckLake reports an update of a row as one ``update_preimage`` and one
        ``update_postimage`` sharing the commit's ``snapshot_id`` and the row's
        ``rowid``; several updates of one row inside one snapshot are reported
        as a single pair. Images are paired on ``(snapshot_id, rowid)``, so a
        row updated in several snapshots yields one pair per snapshot, each
        holding that update's own before and after values. Pairs are ordered by
        ``snapshot_id``, then ``rowid``.

        Only complete pairs are returned. An image whose partner is absent is
        left out. A ``filter_expr`` on a column the update changes removes one
        image of the pair, and so the pair; the remaining image is still in
        :meth:`update_preimages` or :meth:`update_postimages`.

        Limitation: after inlined data is flushed (``ducklake_flush_inlined_data``,
        ``CHECKPOINT``) or files are compacted (``ducklake_merge_adjacent_files``),
        DuckLake's change feed can misreport updates in ways that still leave one
        pre-image and one post-image per key, which this method cannot detect:
        a pair whose two images are identical in place of the real change, an
        update reported as a delete plus an insert (so it is missing here), and,
        for a range starting after the maintenance, a delete from a snapshot
        outside the range. ``ducklake_rewrite_data_files`` also emits a pair with
        identical images for every row it moves. Identical-image pairs are not
        filtered out, since a real update can set a row to its current values. A
        consumer that needs every change across maintenance operations must read
        all change types from :meth:`to_arrow`.

        Raises:
            ValueError: If the ChangeSet lacks a ``change_type``, ``snapshot_id``
                or ``rowid`` column, or if DuckLake reported more than one
                pre-image or more than one post-image for one row in one
                snapshot (seen after inlined data is flushed or files are
                compacted), for which no correct pairing exists.
        """
        self._require_change_type()
        for col in _PAIR_KEY:
            if col not in self._table.column_names:
                raise ValueError(
                    f"updates() requires the '{col}' column to pair update images; "
                    f"this ChangeSet has columns {self.column_names}."
                )

        images: dict[tuple[Any, Any], tuple[list[dict[str, Any]], list[dict[str, Any]]]] = {}
        for side, table in enumerate((self.update_preimages(), self.update_postimages())):
            for row in table.to_pylist():
                key = (row["snapshot_id"], row["rowid"])
                images.setdefault(key, ([], []))[side].append(row)

        pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
        ambiguous: list[tuple[Any, Any]] = []
        for key in sorted(images):
            pres, posts = images[key]
            if len(pres) > 1 or len(posts) > 1:
                ambiguous.append(key)
            elif pres and posts:
                pairs.append((pres[0], posts[0]))

        if ambiguous:
            first = ambiguous[0]
            n_pre, n_post = (len(side) for side in images[first])
            raise ValueError(
                "updates() cannot pair update images: DuckLake reported more than one update image "
                f"for one row in one snapshot (first: {_fmt_key(first)}, with {n_pre} update_preimage "
                f"and {n_post} update_postimage; {len(ambiguous)} such row(s) in total). This is known "
                "to happen after inlined data is flushed or files are compacted. Narrow the range to "
                "exclude that snapshot, or read the raw changes with to_arrow()."
            )
        return pairs

    def has_updates(self) -> bool:
        """Whether there are any update changes."""
        col = self._require_change_type()
        types = self._table.column(col).to_pylist()
        return "update_preimage" in types or "update_postimage" in types

    def summary(self) -> dict[str, int]:
        """Return count of each change type.

        Example: {"insert": 5, "delete": 2, "update_preimage": 1, "update_postimage": 1}
        """
        col = self._require_change_type()
        counts: dict[str, int] = {}
        for ct in self._table.column(col).to_pylist():
            key = str(ct)
            counts[key] = counts.get(key, 0) + 1
        return counts

    def __repr__(self) -> str:
        return f"ChangeSet(num_rows={self.num_rows}, columns={self.column_names})"
