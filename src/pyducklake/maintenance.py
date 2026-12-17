"""Table maintenance operations for Ducklake."""

from __future__ import annotations

import operator
import re
from typing import TYPE_CHECKING, SupportsIndex

if TYPE_CHECKING:
    from pyducklake.catalog import Catalog
    from pyducklake.table import Table

__all__ = ["MaintenanceTable"]

_TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}:\d{2}(\.\d+)?)?$")
_EXPIRE_SNAPSHOT_BATCH_SIZE = 2000


def validate_older_than(value: str) -> None:
    """Validate that older_than looks like a timestamp string."""
    if not _TIMESTAMP_RE.match(value):
        raise ValueError(f"Invalid older_than value: {value!r}. Expected format 'YYYY-MM-DD HH:MM:SS'.")


def snapshot_retention(catalog: Catalog, versions: object) -> tuple[list[int], int]:
    """Return the snapshot IDs to expire and the number kept, for execution and CLI previews."""
    if isinstance(versions, bool) or not isinstance(versions, SupportsIndex):
        raise TypeError("versions must be an integer")
    keep_count = operator.index(versions)
    if keep_count < 1:
        raise ValueError("versions must be at least 1")

    # DuckLake takes IDs to expire. Earlier expirations can leave gaps in the sequence.
    ids = catalog.snapshot_ids()
    return ids[:-keep_count], min(len(ids), keep_count)


class MaintenanceTable:
    """Table maintenance operations. Obtained via ``table.maintenance()``."""

    def __init__(self, table: Table) -> None:
        self._table = table

    def compact(
        self,
        *,
        min_file_size: int | None = None,
        max_file_size: int | None = None,
        max_compacted_files: int | None = None,
    ) -> None:
        """Merge small files into larger ones.

        Operates at the catalog level (ducklake does not support per-table compaction).
        """
        from pyducklake.catalog import escape_string_literal

        catalog_name = self._table.catalog.name
        conn = self._table.catalog.connection

        params: list[str] = [f"'{escape_string_literal(catalog_name)}'"]
        if min_file_size is not None:
            params.append(f"min_file_size := {min_file_size}::UBIGINT")
        if max_file_size is not None:
            params.append(f"max_file_size := {max_file_size}::UBIGINT")
        if max_compacted_files is not None:
            params.append(f"max_compacted_files := {max_compacted_files}::UBIGINT")

        sql = f"CALL ducklake_merge_adjacent_files({', '.join(params)})"
        conn.execute(sql)

    def rewrite_data_files(
        self,
        *,
        delete_threshold: float | None = None,
    ) -> None:
        """Rewrite files with excessive deletions.

        Operates at the catalog level.
        """
        from pyducklake.catalog import escape_string_literal

        catalog_name = self._table.catalog.name
        conn = self._table.catalog.connection

        params: list[str] = [f"'{escape_string_literal(catalog_name)}'"]
        if delete_threshold is not None:
            params.append(f"delete_threshold := {delete_threshold}")

        sql = f"CALL ducklake_rewrite_data_files({', '.join(params)})"
        conn.execute(sql)

    def expire_snapshots(
        self,
        *,
        older_than: str | None = None,
        versions: int | None = None,
        dry_run: bool = False,
    ) -> None:
        """Remove old snapshots across the entire catalog.

        With ``versions``, snapshot IDs are read first and expired in ascending
        batches. A concurrent commit between the read and expire only keeps
        extra snapshots, while a concurrent expiration of the same IDs can
        cause the call to fail.

        Args:
            older_than: Timestamp string (``'YYYY-MM-DD HH:MM:SS'``).
            versions: Keep the newest N snapshots. Must be a positive integer.
            dry_run: If True, report what would be expired without acting.

        Raises:
            TypeError: If ``versions`` is not an integer.
            ValueError: If ``versions`` is less than one or both criteria are given.
        """
        from pyducklake.catalog import escape_string_literal

        if older_than is not None and versions is not None:
            raise ValueError("older_than and versions are mutually exclusive; specify only one expiration criterion.")

        catalog_name = self._table.catalog.name
        conn = self._table.catalog.connection

        if versions is not None:
            to_expire, _ = snapshot_retention(self._table.catalog, versions)
            for i in range(0, len(to_expire), _EXPIRE_SNAPSHOT_BATCH_SIZE):
                batch = to_expire[i : i + _EXPIRE_SNAPSHOT_BATCH_SIZE]
                conn.execute(
                    "CALL ducklake_expire_snapshots(?, versions := ?::UBIGINT[], dry_run := ?)",
                    [catalog_name, batch, dry_run],
                )
            return

        params: list[str] = [f"'{escape_string_literal(catalog_name)}'"]
        if older_than is not None:
            validate_older_than(older_than)
            params.append(f"older_than := '{escape_string_literal(older_than)}'")
        if dry_run:
            params.append("dry_run := true")

        sql = f"CALL ducklake_expire_snapshots({', '.join(params)})"
        conn.execute(sql)

    def cleanup_files(
        self,
        *,
        older_than: str | None = None,
        dry_run: bool = False,
    ) -> None:
        """Delete files scheduled for removal.

        Args:
            older_than: Timestamp string (``'YYYY-MM-DD HH:MM:SS'``).
            dry_run: If True, report what would be cleaned without acting.
        """
        from pyducklake.catalog import escape_string_literal

        catalog_name = self._table.catalog.name
        conn = self._table.catalog.connection

        params: list[str] = [f"'{escape_string_literal(catalog_name)}'"]
        if older_than is not None:
            validate_older_than(older_than)
            params.append(f"older_than := '{escape_string_literal(older_than)}'")
        if dry_run:
            params.append("dry_run := true")

        sql = f"CALL ducklake_cleanup_old_files({', '.join(params)})"
        conn.execute(sql)

    def delete_orphaned_files(self, *, dry_run: bool = False) -> None:
        """Remove untracked files from storage."""
        from pyducklake.catalog import escape_string_literal

        catalog_name = self._table.catalog.name
        conn = self._table.catalog.connection

        params: list[str] = [f"'{escape_string_literal(catalog_name)}'"]
        if dry_run:
            params.append("dry_run := true")

        sql = f"CALL ducklake_delete_orphaned_files({', '.join(params)})"
        conn.execute(sql)

    def checkpoint(self) -> None:
        """Run DuckLake's full maintenance pass over the whole catalog.

        Catalog-wide: every table in this table's catalog is maintained, not
        only this one. Issues ``CHECKPOINT <catalog>``, which DuckLake executes
        as this sequence:

        1. ``ducklake_flush_inlined_data``: write inlined rows to data files.
        2. ``ducklake_expire_snapshots``: expire snapshots older than the
           catalog option ``expire_older_than``. Skipped when that option is
           unset (the default).
        3. ``ducklake_merge_adjacent_files``: compact small files.
        4. ``ducklake_rewrite_data_files``: rewrite files whose deleted
           fraction exceeds the catalog option ``rewrite_delete_threshold``.
        5. ``ducklake_cleanup_old_files``: delete files scheduled for deletion
           longer ago than the catalog option ``delete_older_than``.
        6. ``ducklake_delete_orphaned_files``: delete ``.parquet`` files under
           the data path, subdirectories included, that this catalog does not
           reference and whose modification time is older than
           ``delete_older_than``.

        The per-table ``auto_compact`` option, when false, skips steps 1, 3
        and 4 for that table. ``delete_older_than`` defaults to 2 days.

        Warning:
            Steps 2, 5 and 6 are destructive and cannot be undone. Expired
            snapshots can no longer be time-travelled to. Steps 5 and 6 delete
            files even with no maintenance options configured. Two ways this
            loses live data:

            - Shared data path: step 6 treats every ``.parquet`` file this
              catalog does not reference as an orphan. That includes the live
              data files of another DuckLake catalog using the same data path,
              and any other tool's ``.parquet`` files there; checkpointing one
              catalog can make another catalog's tables unreadable. Give each
              catalog its own data path.
            - ``delete_older_than`` set too low: a file written by a
              transaction that has not committed yet, or still being read by an
              open reader, can be deleted. Keep the option longer than the
              longest write transaction and the longest read.

            Set the options with :meth:`Catalog.set_option`, or call the
            individual methods of this class for finer control;
            :meth:`compact` alone deletes nothing.
        """
        _checkpoint_catalog(self._table.catalog)


def _checkpoint_catalog(catalog: Catalog) -> None:
    """Run ``CHECKPOINT`` on ``catalog``; see :meth:`MaintenanceTable.checkpoint`.

    Shared by :meth:`MaintenanceTable.checkpoint` and the CLI ``checkpoint`` command.
    """
    from pyducklake.catalog import quote_identifier

    catalog.connection.execute(f"CHECKPOINT {quote_identifier(catalog.name)}")
