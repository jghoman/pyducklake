"""pyducklake CLI — command-line interface for Ducklake catalogs."""

from __future__ import annotations

import json
import sys
from typing import Any

import click

from pyducklake import __version__
from pyducklake.catalog import Catalog
from pyducklake.exceptions import NoSuchTableError

__all__ = ["cli"]


def _open_catalog(ctx: click.Context) -> Catalog:
    """Create a Catalog from context options."""
    obj: dict[str, Any] = ctx.obj
    kwargs: dict[str, Any] = {}
    if obj["data_path"] is not None:
        kwargs["data_path"] = obj["data_path"]
    return Catalog(obj["catalog_name"], obj["uri"], **kwargs)


def _output_format(ctx: click.Context) -> str:
    obj: dict[str, Any] = ctx.obj
    fmt: str = obj["output_format"]
    return fmt


def _echo_table(headers: list[str], rows: list[list[str]], ctx: click.Context) -> None:
    """Output tabular data as text or JSON."""
    if _output_format(ctx) == "json":
        records = [dict(zip(headers, row)) for row in rows]
        click.echo(json.dumps(records, indent=2, default=str))
        return

    if not rows:
        # Print headers only
        click.echo("  ".join(headers))
        return

    # Compute column widths
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    # Header
    header_line = "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))
    click.echo(header_line)

    # Rows
    for row in rows:
        line = "  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row))
        click.echo(line)


def _resolve_table_identifier(table: str) -> str | tuple[str, str]:
    """Parse 'namespace.table' or just 'table'."""
    parts = table.split(".", 1)
    if len(parts) == 2:
        return (parts[0], parts[1])
    return table


@click.group()
@click.option("--uri", required=True, help="Metadata database URI (e.g., 'meta.duckdb', 'postgres:dbname=mydb')")
@click.option("--catalog", "catalog_name", default="default", help="Catalog name")
@click.option("--data-path", default=None, help="Data file storage path")
@click.option("--output", "output_format", type=click.Choice(["text", "json"]), default="text")
@click.pass_context
def cli(ctx: click.Context, uri: str, catalog_name: str, data_path: str | None, output_format: str) -> None:
    """pyducklake — CLI for Ducklake catalogs."""
    ctx.ensure_object(dict)
    ctx.obj["uri"] = uri
    ctx.obj["catalog_name"] = catalog_name
    ctx.obj["data_path"] = data_path
    ctx.obj["output_format"] = output_format


# --- Namespace commands ---


@cli.command("list-namespaces")
@click.pass_context
def list_namespaces(ctx: click.Context) -> None:
    """List all namespaces."""
    cat = _open_catalog(ctx)
    try:
        namespaces = cat.list_namespaces()
        _echo_table(["namespace"], [[ns] for ns in namespaces], ctx)
    finally:
        cat.close()


@cli.command("create-namespace")
@click.argument("namespace")
@click.pass_context
def create_namespace(ctx: click.Context, namespace: str) -> None:
    """Create a namespace."""
    cat = _open_catalog(ctx)
    try:
        cat.create_namespace(namespace)
        click.echo(f"Created namespace: {namespace}")
    finally:
        cat.close()


@cli.command("drop-namespace")
@click.argument("namespace")
@click.pass_context
def drop_namespace(ctx: click.Context, namespace: str) -> None:
    """Drop a namespace."""
    cat = _open_catalog(ctx)
    try:
        cat.drop_namespace(namespace)
        click.echo(f"Dropped namespace: {namespace}")
    finally:
        cat.close()


# --- Table commands ---


@cli.command("list-tables")
@click.option("--namespace", "-n", default="main")
@click.pass_context
def list_tables(ctx: click.Context, namespace: str) -> None:
    """List tables in a namespace."""
    cat = _open_catalog(ctx)
    try:
        tables = cat.list_tables(namespace)
        _echo_table(["namespace", "table"], [[ns, name] for ns, name in tables], ctx)
    finally:
        cat.close()


@cli.command("describe")
@click.argument("table")
@click.pass_context
def describe(ctx: click.Context, table: str) -> None:
    """Describe a table (show schema, partition spec, sort order)."""
    cat = _open_catalog(ctx)
    try:
        tbl = cat.load_table(_resolve_table_identifier(table))

        # Schema
        click.echo("Schema:")
        headers = ["field_id", "name", "type", "required"]
        rows = [[str(f.field_id), f.name, repr(f.field_type), str(f.required)] for f in tbl.schema.fields]
        _echo_table(headers, rows, ctx)

        click.echo("")

        # Partition spec
        click.echo(f"Partition spec: {tbl.spec!r}")

        # Sort order
        click.echo(f"Sort order: {tbl.sort_order!r}")
    except NoSuchTableError:
        click.echo(f"Error: table '{table}' does not exist.", err=True)
        ctx.exit(1)
    finally:
        cat.close()


@cli.command("schema")
@click.argument("table")
@click.pass_context
def show_schema(ctx: click.Context, table: str) -> None:
    """Show table schema."""
    cat = _open_catalog(ctx)
    try:
        tbl = cat.load_table(_resolve_table_identifier(table))
        headers = ["field_id", "name", "type", "required"]
        rows = [[str(f.field_id), f.name, repr(f.field_type), str(f.required)] for f in tbl.schema.fields]
        _echo_table(headers, rows, ctx)
    except NoSuchTableError:
        click.echo(f"Error: table '{table}' does not exist.", err=True)
        ctx.exit(1)
    finally:
        cat.close()


@cli.command("spec")
@click.argument("table")
@click.pass_context
def show_spec(ctx: click.Context, table: str) -> None:
    """Show partition spec."""
    cat = _open_catalog(ctx)
    try:
        tbl = cat.load_table(_resolve_table_identifier(table))
        spec = tbl.spec
        if _output_format(ctx) == "json":
            if spec.is_unpartitioned:
                click.echo(json.dumps({"spec": "UNPARTITIONED"}))
            else:
                fields = [
                    {"source_column": f.source_column, "transform": f.transform.to_sql() or "identity"}
                    for f in spec.fields
                ]
                click.echo(json.dumps({"fields": fields}, indent=2))
        else:
            click.echo(repr(spec))
    except NoSuchTableError:
        click.echo(f"Error: table '{table}' does not exist.", err=True)
        ctx.exit(1)
    finally:
        cat.close()


@cli.command("snapshots")
@click.argument("table")
@click.pass_context
def show_snapshots(ctx: click.Context, table: str) -> None:
    """List table snapshots."""
    cat = _open_catalog(ctx)
    try:
        tbl = cat.load_table(_resolve_table_identifier(table))
        snapshots = tbl.snapshots()
        headers = ["snapshot_id", "timestamp", "schema_version"]
        rows = [[str(s.snapshot_id), str(s.timestamp), str(s.schema_version)] for s in snapshots]
        _echo_table(headers, rows, ctx)
    except NoSuchTableError:
        click.echo(f"Error: table '{table}' does not exist.", err=True)
        ctx.exit(1)
    finally:
        cat.close()


@cli.command("files")
@click.argument("table")
@click.pass_context
def show_files(ctx: click.Context, table: str) -> None:
    """List data files for a table."""
    cat = _open_catalog(ctx)
    try:
        tbl = cat.load_table(_resolve_table_identifier(table))
        files_arrow = tbl.inspect().files()
        if _output_format(ctx) == "json":
            records = files_arrow.to_pydict()
            click.echo(json.dumps(records, indent=2, default=str))
        else:
            if files_arrow.num_rows == 0:
                click.echo("No data files.")
            else:
                col_names = files_arrow.column_names
                click.echo("  ".join(col_names))
                for i in range(files_arrow.num_rows):
                    row_vals = [str(files_arrow.column(c)[i].as_py()) for c in col_names]
                    click.echo("  ".join(row_vals))
    except NoSuchTableError:
        click.echo(f"Error: table '{table}' does not exist.", err=True)
        ctx.exit(1)
    finally:
        cat.close()


# --- Maintenance commands ---


@cli.command("compact")
@click.argument("table")
@click.pass_context
def compact(ctx: click.Context, table: str) -> None:
    """Compact small files."""
    cat = _open_catalog(ctx)
    try:
        from pyducklake.catalog import escape_string_literal

        # Validate the table exists
        cat.load_table(_resolve_table_identifier(table))
        cat_name = escape_string_literal(cat.name)
        cat.connection.execute(f"CALL ducklake_merge_adjacent_files('{cat_name}')")
        click.echo(f"Compacted: {table}")
    except NoSuchTableError:
        click.echo(f"Error: table '{table}' does not exist.", err=True)
        ctx.exit(1)
    finally:
        cat.close()


@cli.command("expire-snapshots")
@click.argument("table")
@click.option("--versions", type=click.IntRange(min=1), default=None, help="Number of newest catalog snapshots to keep")
@click.option("--older-than", default=None, help="Expire snapshots older than this timestamp")
@click.option("--dry-run", is_flag=True, help="Show what would be expired without doing it")
@click.pass_context
def expire_snapshots(
    ctx: click.Context,
    table: str,
    versions: int | None,
    older_than: str | None,
    dry_run: bool,
) -> None:
    """Expire old snapshots across the catalog. --versions and --older-than are mutually exclusive."""
    from pyducklake.maintenance import snapshot_retention, validate_older_than

    if older_than is not None and versions is not None:
        raise click.UsageError("--older-than and --versions are mutually exclusive; give only one.", ctx)
    if older_than is not None:
        try:
            validate_older_than(older_than)
        except ValueError as e:
            raise click.UsageError(str(e), ctx) from e

    cat = _open_catalog(ctx)
    try:
        tbl = cat.load_table(_resolve_table_identifier(table))

        if dry_run:
            if versions is not None:
                to_expire, keep = snapshot_retention(cat, versions)
                click.echo(f"Catalog {cat.name} has {len(to_expire) + keep} snapshot(s).")
                click.echo(f"Would expire {len(to_expire)} snapshot(s) (keeping {keep}).")
            else:
                click.echo(f"Catalog {cat.name} has {len(cat.snapshot_ids())} snapshot(s).")
                if older_than is not None:
                    click.echo(f"Would expire snapshots older than {older_than}.")
            click.echo("Dry run — no changes made.")
        else:
            tbl.maintenance().expire_snapshots(older_than=older_than, versions=versions)
            click.echo(f"Expired snapshots for catalog: {cat.name}")
    except NoSuchTableError as e:
        raise click.UsageError(f"table '{table}' does not exist.", ctx) from e
    finally:
        cat.close()


_CHECKPOINT_PROMPT = (
    "This runs the full DuckLake maintenance pass for the whole catalog and permanently deletes "
    "unreferenced .parquet files under the data path older than delete_older_than (default 2 days), "
    "including other catalogs' or tools' files there. Use 'compact' for non-destructive compaction. Continue?"
)


def _stdin_is_tty() -> bool:
    return sys.stdin.isatty()


@cli.command("checkpoint")
@click.option(
    "--yes",
    "-y",
    is_flag=True,
    help="Run without the confirmation prompt (required when stdin is not a terminal).",
)
@click.pass_context
def checkpoint(ctx: click.Context, yes: bool) -> None:
    """Run the full DuckLake maintenance pass for the whole catalog.

    Flushes inlined data, expires snapshots older than the catalog option
    expire_older_than (skipped when unset), merges and rewrites data files,
    then permanently deletes files scheduled for deletion and unreferenced
    .parquet files under the data path (subdirectories included) older than
    delete_older_than (default 2 days). Unreferenced files include live data
    of any other catalog or tool sharing the data path. Expired snapshots and
    deleted files cannot be recovered.

    Asks for confirmation on a terminal unless --yes is given; without
    --yes and with stdin not a terminal (piped or redirected), refuses with
    a usage error. Use 'compact' for non-destructive compaction.
    """
    if not yes:
        if not _stdin_is_tty():
            raise click.UsageError(
                "Refusing to run checkpoint without --yes: stdin is not a terminal, "
                "so the confirmation prompt cannot be answered interactively."
            )
        click.confirm(_CHECKPOINT_PROMPT, abort=True)
    cat = _open_catalog(ctx)
    try:
        from pyducklake.maintenance import _checkpoint_catalog  # pyright: ignore[reportPrivateUsage]

        _checkpoint_catalog(cat)
        click.echo("Checkpoint complete.")
    finally:
        cat.close()


# --- Version ---


@cli.command("version")
def show_version() -> None:
    """Show pyducklake version."""
    click.echo(__version__)
