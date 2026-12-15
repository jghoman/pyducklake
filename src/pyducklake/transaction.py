"""Multi-operation transaction support for Ducklake catalogs."""

from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb

from pyducklake.exceptions import DucklakeError, TransactionAlreadyActiveError

if TYPE_CHECKING:
    from pyducklake.catalog import Catalog
    from pyducklake.table import Table

__all__ = ["Transaction"]


def _connection_in_transaction(conn: duckdb.DuckDBPyConnection) -> bool:
    """Return True if an explicit transaction is open on ``conn``.

    DuckDB exposes no autocommit flag, so this compares
    ``current_transaction_id()`` across two statements.  It relies on DuckDB
    behaviour that is observed but not documented as an API:

    - in autocommit mode each statement runs in its own transaction with a
      new transaction id;
    - the id is stable for the life of an explicit transaction;
    - an aborted transaction (a statement failed after ``BEGIN``) rejects
      every statement with ``TransactionException`` until ``ROLLBACK``.

    The tests that pin these assumptions are the canary for DuckDB upgrades.
    ``txid_current()`` is not used: it raises ``InternalException`` when the
    connection's default database is a DuckLake catalog (``USE <catalog>``).

    Inside an open transaction the probe only reads, and leaves that
    transaction usable, unlike probing with ``BEGIN``: a rejected ``BEGIN``
    aborts the open transaction.  Outside one, each probe statement runs as
    its own short read-only autocommit transaction.

    The check is not atomic with a ``BEGIN`` that follows it, so it does not
    protect two threads sharing one connection (which DuckDB's Python API
    does not support anyway).
    """
    try:
        first = conn.execute("SELECT current_transaction_id()").fetchone()
        second = conn.execute("SELECT current_transaction_id()").fetchone()
    except duckdb.TransactionException:
        return True
    return first == second


class Transaction:
    """Multi-operation transaction on a Ducklake catalog.

    Groups multiple write operations (append, overwrite, delete, schema changes)
    into a single atomic commit = single snapshot.

    Usage:
        with catalog.begin_transaction() as txn:
            tbl = txn.load_table("my_table")
            tbl.append(df1)
            tbl.delete(EqualTo("status", "old"))

            tbl2 = txn.load_table("other_table")
            tbl2.append(df2)
        # auto-commits on clean exit, rolls back on exception

    Or without context manager:
        txn = catalog.begin_transaction()
        # ... operations ...
        txn.commit()  # or txn.rollback()

    Transactions do not nest: only one may be open on a catalog's connection
    at a time, whether opened by another ``Transaction`` or by a raw
    ``BEGIN``.  Commit or roll back the open one first.
    """

    def __init__(self, catalog: Catalog) -> None:
        """Begin a transaction on the catalog's connection.

        Raises:
            TransactionAlreadyActiveError: If a transaction is already open
                on the catalog's connection.  The open transaction is left
                untouched.
        """
        self._catalog = catalog
        self._committed = False
        self._rolled_back = False
        conn = self._catalog.connection
        if _connection_in_transaction(conn):
            raise TransactionAlreadyActiveError(
                "A transaction is already open on this catalog's connection; "
                "commit or roll it back before beginning another (transactions do not nest)"
            )
        conn.execute("BEGIN TRANSACTION")

    def load_table(self, identifier: str | tuple[str, str]) -> Table:
        """Load a table within this transaction context."""
        return self._catalog.load_table(identifier)

    def commit(self) -> None:
        """Commit the transaction."""
        if self._committed or self._rolled_back:
            raise DucklakeError("Transaction already finalized")
        self._catalog.connection.execute("COMMIT")
        self._committed = True

    def rollback(self) -> None:
        """Roll back the transaction."""
        if self._committed or self._rolled_back:
            raise DucklakeError("Transaction already finalized")
        self._catalog.connection.execute("ROLLBACK")
        self._rolled_back = True

    @property
    def is_active(self) -> bool:
        """True if the transaction has not been committed or rolled back."""
        return not self._committed and not self._rolled_back

    def __enter__(self) -> Transaction:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        if self._committed or self._rolled_back:
            return
        if exc_type is not None:
            self.rollback()
        else:
            self.commit()
