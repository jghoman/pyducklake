"""Multi-operation transaction support for Ducklake catalogs."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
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


@contextmanager
def join_or_begin_transaction(conn: duckdb.DuckDBPyConnection) -> Iterator[None]:
    """Run the statements in the ``with`` body atomically on ``conn``.

    If a transaction is already open on ``conn`` (a :class:`Transaction` or a
    raw ``BEGIN``), the body joins it: nothing is begun, committed or rolled
    back here, and atomicity is the caller's.  If the body raises, the caller
    must roll its transaction back, not commit it: whether DuckDB has aborted
    the transaction depends on the error.  If it has not, a commit keeps
    whatever statements succeeded; if it has, ``COMMIT`` returns without error
    and keeps none of the transaction's writes.  A note saying to roll back is
    added to the exception.

    Otherwise the body runs in a new transaction that is committed when the
    body completes and rolled back when it raises; the body's exception is
    re-raised.  A failed ``BEGIN`` or ``COMMIT`` raises from here.  After any
    of these failures, if a transaction may still be open on ``conn``, one more
    ``ROLLBACK`` is tried, so later statements do not silently join a stale
    transaction.  A cleanup failure is added to the original error as a
    note.  The one exception: an interrupt (such as ``KeyboardInterrupt``)
    during cleanup of an ordinary error is raised instead, with the original
    error as its context; see :func:`_close_stale_transaction`.
    """
    if _connection_in_transaction(conn):
        try:
            yield
        except BaseException as exc:
            exc.add_note("The enclosing transaction must be rolled back, not committed.")
            raise
        return
    in_body = False  # True from after BEGIN until the body finishes: cleanup can ROLLBACK at once
    try:
        conn.execute("BEGIN TRANSACTION")
        in_body = True
        yield
        in_body = False
        conn.execute("COMMIT")
    except BaseException as exc:
        _close_stale_transaction(conn, exc, rollback_first=in_body)
        raise


_FAILED = object()


def _close_stale_transaction(
    conn: duckdb.DuckDBPyConnection, exc: BaseException, *, rollback_first: bool = False
) -> None:
    """Roll back a transaction left open on ``conn`` by the failure ``exc``.

    With ``rollback_first`` a ``ROLLBACK`` is issued straight away; the state
    is checked only if it fails.  A state check that fails counts as "open",
    so ``ROLLBACK`` is retried; the state is checked once more only if that
    retry fails too.

    Cleanup failures are recorded as notes on ``exc``, the error being
    propagated, and never replace it -- except that an interrupt (a
    non-``Exception``, e.g. a second Ctrl-C) during cleanup of an ordinary
    ``Exception`` is raised once cleanup has finished, with ``exc`` as its
    context, so that a handler catching ``Exception`` cannot swallow it.
    """
    interrupts: list[BaseException] = []

    def attempt(failure: str, step: Callable[[], object]) -> object:
        try:
            return step()
        except BaseException as cleanup_exc:
            exc.add_note(f"{failure}: {cleanup_exc!r}")
            if isinstance(exc, Exception) and not isinstance(cleanup_exc, Exception):
                interrupts.append(cleanup_exc)
            return _FAILED

    def rollback() -> object:
        return conn.execute("ROLLBACK")

    def check() -> object:
        return attempt("Checking the transaction state failed", lambda: _connection_in_transaction(conn))

    if not (rollback_first and attempt("ROLLBACK after this error also failed", rollback) is not _FAILED):
        if check() is not False and attempt("Retrying ROLLBACK failed", rollback) is _FAILED:
            state = check()
            if state is True:
                exc.add_note(
                    "The connection still has an open transaction; roll it back before using the catalog again."
                )
            elif state is _FAILED:
                exc.add_note(
                    "The connection's transaction state is unknown; if a transaction is open, "
                    "roll it back before using the catalog again."
                )
    if interrupts:
        raise interrupts[0]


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
