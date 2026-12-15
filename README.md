# pyducklake

[![PyPI version](https://img.shields.io/pypi/v/pyducklake)](https://pypi.org/project/pyducklake/)
[![CI](https://img.shields.io/github/actions/workflow/status/jghoman/pyducklake/ci.yml?branch=main&label=CI)](https://github.com/jghoman/pyducklake/actions)
[![codecov](https://codecov.io/gh/jghoman/pyducklake/graph/badge.svg)](https://codecov.io/gh/jghoman/pyducklake)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Python](https://img.shields.io/pypi/pyversions/pyducklake)](https://pypi.org/project/pyducklake/)
[![Downloads](https://static.pepy.tech/badge/pyducklake)](https://pepy.tech/project/pyducklake)
[![Patches welcome](https://img.shields.io/badge/PRs-welcome-brightgreen)](https://github.com/jghoman/pyducklake/pulls)
[![GitHub Actions Security Analysis with zizmor 🌈](https://github.com/jghoman/pyducklake/actions/workflows/zizmor.yml/badge.svg)](https://github.com/jghoman/pyducklake/actions/workflows/zizmor.yml)[![Dependabot Updates](https://github.com/jghoman/pyducklake/actions/workflows/dependabot/dependabot-updates/badge.svg)](https://github.com/jghoman/pyducklake/actions/workflows/dependabot/dependabot-updates)

A Python SDK for [Ducklake](https://ducklake.select), providing a [pyiceberg](https://py.iceberg.apache.org/)-like API for the Ducklake lakehouse format.

## What is pyducklake?

pyducklake is to Ducklake what pyiceberg is to Apache Iceberg: a native Python client for catalog management, table operations, schema evolution, and data I/O. It connects to a Ducklake metadata database (DuckDB, PostgreSQL, MySQL, or SQLite) and reads/writes Parquet data files via DuckDB's ducklake extension. The result is a zero-infrastructure lakehouse you can spin up with a single Python import.

## Installation

```bash
# Core (DuckDB + PyArrow)
pip install pyducklake

# With optional output format support
pip install pyducklake[pandas]
pip install pyducklake[polars]
pip install pyducklake[all]
```

**Development install:**

```bash
git clone https://github.com/your-org/pyducklake.git
cd pyducklake
uv sync
```

## Quick Start

```python
import pyarrow as pa
from pyducklake import Catalog, Schema, required, optional, IntegerType, StringType

# 1. Create a catalog (DuckDB file as metadata store)
catalog = Catalog("my_lake", "meta.duckdb", data_path="./data")

# 2. Define a schema
schema = Schema.of(
    required("id", IntegerType()),
    optional("name", StringType()),
    optional("email", StringType()),
)

# 3. Create a table and write data
table = catalog.create_table("users", schema)
table.append(pa.table({
    "id": [1, 2, 3],
    "name": ["Alice", "Bob", "Carol"],
    "email": ["alice@example.com", "bob@example.com", "carol@example.com"],
}))

# 4. Read data
table.scan().to_arrow()                  # full table
table.scan("id > 1").to_arrow()          # filtered
table.scan().select("name").to_arrow()   # projected
table.scan().count()                     # row count
```

See [`examples/quickstart/`](examples/quickstart/) for the full runnable version.

## Opt-in append profiles

Set the catalog property `pyducklake_profile_append` to `"true"` to capture a
DuckDB JSON profile for each `Table.append()` call. PyDuckLake enables
in-memory profiling only around the INSERT, captures it before the temporary
Arrow view is removed, and emits one redacted `pyducklake_append_profile` log
event. The event contains fixed latency, memory, spill, and operator-timing
fields, but excludes SQL and DuckDB `extra_info` fields.

```python
catalog = Catalog(
    "my_lake",
    "metadata.duckdb",
    data_path="./data",
    properties={"pyducklake_profile_append": "true"},
)
```

The setting is per-catalog, so callers that create one catalog per destination
can enable it for a single destination. It is intended for targeted diagnosis;
do not combine it with DuckDB's own profiling settings.

## Comparison with pyiceberg

pyducklake follows pyiceberg's API patterns where they make sense, but takes advantage of Ducklake's architecture (SQL metadata database vs file-based manifests) to provide features that are difficult or impossible in pyiceberg.

### Feature Comparison

| Feature | pyducklake | pyiceberg |
|---------|-----------|-----------|
| **Metadata storage** | SQL database (DuckDB, Postgres, MySQL, SQLite) | Files (JSON, Avro manifests) |
| **Catalog backends** | 4 (DuckDB, PostgreSQL, MySQL, SQLite) | 7 (REST, Hive, Glue, DynamoDB, SQL, BigQuery, In-memory) |
| **Schema definition** | `Schema.of()` with `required()`/`optional()` helpers | `Schema()` with `NestedField()` |
| **Read formats** | Arrow, pandas, Polars, DuckDB, RecordBatchReader, PyArrow Dataset | Arrow, pandas, DuckDB, Ray, Polars |
| **Write inputs** | Arrow, Polars, any PyCapsule (`__arrow_c_stream__`), RecordBatchReader | Arrow only |
| **Append** | Yes | Yes |
| **Overwrite** | Yes (full or filtered) | Yes (full or filtered) |
| **Delete** | Yes | Yes |
| **Upsert / Merge** | Yes, with `UpsertResult` counts | Yes (v0.7+) |
| **Streaming writes** | `append_batches()` from RecordBatchReader or iterator | No |
| **Schema evolution** | Add, drop, rename, widen type, set/drop NOT NULL | Add, drop, rename, widen, reorder, union-by-name |
| **Column reordering** | No (Ducklake limitation) | Yes |
| **Identifier fields** | No (not in Ducklake spec) | Yes |
| **Partitioning** | Identity, year, month, day, hour | Identity, bucket, truncate, year, month, day, hour |
| **Bucket/truncate transforms** | No (Ducklake limitation) | Yes |
| **Sort orders** | Yes (applied during writes and compaction) | Spec only (not applied during writes) |
| **Time travel** | By snapshot ID or timestamp | By snapshot ID, ref name, or timestamp |
| **Snapshot branches/tags** | No (not in Ducklake spec) | Yes |
| **Snapshot rollback** | `rollback_to_snapshot()`, `rollback_to_timestamp()` | Not implemented (long-standing request) |
| **Change data capture** | `ChangeSet` with filtering, column projection, timestamp bounds, update pre/post image correlation | Not implemented (long-standing request) |
| **Transactions** | Multi-table atomic commits via SQL transactions | Single-table only |
| **Encryption** | Per-file Parquet encryption (catalog-level) | Not implemented (long-standing request) |
| **Table maintenance** | Compact, expire snapshots, rewrite files, cleanup, checkpoint | Expire snapshots (limited) |
| **Views** | Full CRUD + scannable `View` class | Not implemented |
| **Metadata compaction** | Not needed (SQL database) | Not implemented (long-standing request) |
| **Memory management** | DuckDB can spill joins, aggregations and sorts to disk within its memory limit; a plain scan has nothing to spill, and Arrow results handed to Python are outside that limit. `to_arrow()`, `to_pandas()`, `to_polars()`, `to_ray()` and `to_arrow_dataset()` hold the full result in memory; `to_arrow_batch_reader()` returns it in batches | Can OOM on large scans |
| **Concurrency** | Serializable isolation via database transactions | Optimistic concurrency (no retry) |
| **External file registration** | `add_files()` with `allow_missing`/`ignore_extra_columns` | `add_files()` |
| **Inspect API** | Snapshots, files, history, partitions | Snapshots, files, manifests, entries, refs, partitions |
| **PyArrow Dataset interface** | `table.to_arrow_dataset()` (in-memory) | Not implemented (long-standing request) |
| **CLI** | 13 commands with text/JSON output | Full CLI |
| **Zero-infrastructure quickstart** | Yes (DuckDB file) | Requires catalog service |
| **Package size** | ~3 deps (duckdb, pyarrow, click) | ~200MB with PyArrow + optional deps |

### API Comparison

| Operation | pyducklake | pyiceberg |
|-----------|-----------|-----------|
| Load catalog | `Catalog("name", "uri")` | `load_catalog("name", **props)` |
| Create table | `catalog.create_table(id, schema)` | `catalog.create_table(id, schema)` |
| Load table | `catalog.load_table(id)` | `catalog.load_table(id)` |
| Scan | `table.scan().filter(...).select(...).to_arrow()` | `table.scan(row_filter=..., selected_fields=...).to_arrow()` |
| Append | `table.append(df)` | `table.append(df)` |
| Schema evolution | `with table.update_schema() as u: u.add_column(...)` | `with table.update_schema() as u: u.add_column(...)` |
| Partitioning | `with table.update_spec() as s: s.add_field(...)` | `with table.update_spec() as s: s.add_field(...)` |
| Transaction | `with catalog.begin_transaction() as txn: ...` | Not available |
| CDC | `table.table_changes(start, end).updates()` | Not available |
| Rollback | `table.rollback_to_snapshot(id)` | Not available |

## Metadata Backends

| Backend    | URI Example                                       |
|------------|---------------------------------------------------|
| DuckDB     | `Catalog("lake", "meta.duckdb")`                  |
| PostgreSQL | `Catalog("lake", "postgres:dbname=mydb host=localhost")` |
| MySQL      | `Catalog("lake", "mysql:host=localhost database=mydb")`  |
| SQLite     | `Catalog("lake", "sqlite:meta.sqlite")`           |

All backends expose the same API. Swap the URI and everything else stays the same.

## Features

### Catalog Management

Create, list, and drop namespaces, tables, and views.

```python
catalog.create_namespace("analytics")
catalog.list_namespaces()            # ["main", "analytics"]
catalog.list_tables("analytics")     # [("analytics", "events"), ...]

table = catalog.create_table(("analytics", "events"), schema)
catalog.rename_table("events", "events_v2")
catalog.drop_table("events_v2")
```

### Views

Full view lifecycle with scannable `View` objects.

```python
view = catalog.create_view("active_users", "SELECT * FROM users WHERE active = true")
view = catalog.load_view("active_users")

# Views are scannable, just like tables
view.scan().to_arrow()
view.scan("id > 100").select("name").to_pandas()
view.to_arrow_dataset()

catalog.create_or_replace_view("active_users", "SELECT * FROM users WHERE status = 'active'")
catalog.rename_view("active_users", "current_users")
catalog.list_views()
catalog.drop_view("current_users")
```

### Schema Definition

Use `Schema.of()` with `required()` / `optional()` helpers for concise schema definitions.

```python
from pyducklake import (
    Schema, required, optional,
    IntegerType, StringType, DoubleType, TimestampType,
    ListType, StructType, MapType, NestedField,
)

schema = Schema.of(
    required("id", IntegerType()),
    optional("name", StringType()),
    optional("score", DoubleType()),
    optional("tags", ListType(element_type=StringType())),
)

# Dict shorthand (all fields optional)
schema = Schema.of({"id": IntegerType(), "name": StringType()})
```

### Reading Data

`DataScan` is an immutable builder. Chain methods and materialize with a terminal call.

```python
scan = table.scan()

# Output formats
scan.to_arrow()                # pyarrow.Table
scan.to_pandas()               # pandas.DataFrame
scan.to_polars()               # polars.DataFrame
scan.to_duckdb()               # duckdb.DuckDBPyRelation
scan.to_arrow_batch_reader()   # pa.RecordBatchReader (batches, single pass)
scan.to_arrow_dataset()        # pyarrow.dataset.Dataset (in memory, engine interop)
scan.count()                   # int

# Filtering, projection, limit
table.scan("price > 10.0").select("name", "price").with_limit(100).to_arrow()
```

The `to_arrow_dataset()` method returns a standard PyArrow Dataset, enabling interop with DuckDB, Polars, DataFusion, Dask, and any other engine that consumes the PyArrow dataset API. The dataset is built from the full scan result, read into memory when the method is called: it can be scanned repeatedly and is unaffected by later writes, but memory use is proportional to the result size.

For results that do not fit in memory, use `to_arrow_batch_reader(batch_size=...)`. It returns the result in batches and does not hold the whole result at once; peak memory depends on the batch size and on the platform's allocator. On macOS, large batches of long strings can leave process memory high, and a smaller `batch_size` (e.g. 122880) avoids it. The reader is single-pass and runs on the catalog's DuckDB connection: any other statement on that connection (through the catalog or its tables) before the reader is exhausted ends the stream early, with no error, so consume it fully first.

For a lazy, re-scannable source, `scan.to_duckdb()` returns a DuckDB relation that re-executes on each consumption and can be passed to anything that accepts an Arrow PyCapsule stream (e.g. `polars.DataFrame(rel)`, `pyarrow.table(rel)`) or queried by DuckDB on the catalog connection. Each execution reads the latest snapshot unless the scan pins one (`with_snapshot()` / `with_timestamp()`), and it has the same connection caveat as the batch reader.

### Writing Data

```python
import pyarrow as pa

df = pa.table({"id": [1, 2], "value": [10.0, 20.0]})

table.append(df)                                    # append rows
table.overwrite(df)                                 # replace all data
table.overwrite(df, overwrite_filter="id < 10")     # replace matching rows
table.delete("id = 1")                              # delete matching rows
result = table.upsert(df, join_cols=["id"])          # merge
print(result.rows_updated, result.rows_inserted)
```

`upsert()` casts the source to the table's column types and matches rows with `=` on every join column. Each source row must have a distinct, non-NULL join key after that cast (`"1"` and `"01"` are the same INTEGER key), or `ValueError` is raised before anything is written. `rows_updated` counts target rows rewritten (a key matching several target rows counts each), and `rows_inserted` counts rows added. The counts are exact inside a transaction, or when no other connection writes the table during the upsert; a concurrent write can make them wrong, including a negative `rows_updated`.

**Streaming writes** for memory-efficient ingestion:

```python
reader = pa.RecordBatchReader.from_batches(schema, batch_iterator)
table.append_batches(reader)
```

**Arrow PyCapsule interface** — pass Polars DataFrames, nanoarrow arrays, or any object implementing `__arrow_c_stream__` directly to `append()`, `overwrite()`, and `upsert()`:

```python
import polars as pl
df = pl.DataFrame({"id": [1, 2], "value": [10.0, 20.0]})
table.append(df)  # no conversion needed
```

**External file registration:**

```python
table.add_files(
    ["s3://bucket/data.parquet"],
    allow_missing=True,          # fill missing columns with defaults
    ignore_extra_columns=True,   # drop columns not in schema
)
```

See [`examples/etl_pipeline/`](examples/etl_pipeline/) for a full ETL workflow.

### Schema Evolution

Use the `update_schema()` context manager to batch changes.

```python
with table.update_schema() as update:
    update.add_column("email", StringType())
    update.rename_column("score", "points")
    update.update_column("points", BigIntType())  # type widening
    update.drop_column("old_field")
    update.set_nullability("email", required=True)
```

See [`examples/schema_evolution/`](examples/schema_evolution/) for all operations.

### Partitioning

Hidden partitioning with identity and temporal transforms.

```python
from pyducklake import DAY, IDENTITY

with table.update_spec() as spec:
    spec.add_field("event_date", DAY)
    spec.add_field("region", IDENTITY)

table.spec               # current partition spec
table.spec.is_unpartitioned  # False
```

### Sort Orders

Configure sort orders applied during writes and compaction.

```python
from pyducklake import SortDirection, NullOrder

with table.update_sort_order() as sort:
    sort.add_field("timestamp", SortDirection.ASC, NullOrder.NULLS_LAST)
    sort.add_field("id", SortDirection.ASC)

# Writes automatically respect the sort order
table.append(unsorted_data)  # data written in sorted order
```

### Time Travel

Query historical table state by snapshot ID or timestamp.

```python
from datetime import datetime

# By snapshot ID
table.scan().with_snapshot(snap_id).to_arrow()

# By timestamp
table.scan().with_timestamp(datetime(2024, 1, 15)).to_arrow()

# Rollback to a previous state
table.rollback_to_snapshot(snap_id)
table.rollback_to_timestamp(datetime(2024, 1, 15))

# List snapshots
for snap in table.snapshots():
    print(snap.snapshot_id, snap.timestamp)
```

Rollback restores data, not schema, partitioning or sort order. It is atomic
and commits one snapshot; none when the target is the catalog's current
snapshot or the table is empty both now and at the target. Rolling back to an
older snapshot always rewrites the table, even if it has not changed since.
Columns are matched by DuckLake column id: renamed columns keep their values,
widened columns are cast, columns added since are NULL, values of dropped
columns are not restored, and a nested column whose fields changed is refused.
A table renamed since the target cannot be rolled back. Rollback cannot be
used inside a transaction (it raises `DucklakeError`): time travel inside a
transaction sees that transaction's own uncommitted writes.

See [`examples/time_travel/`](examples/time_travel/) for a full walkthrough.

### Change Data Capture

Query row-level changes between snapshots or timestamps, with filtering, column projection, and update correlation.

```python
from datetime import datetime, timedelta

# All changes between snapshots
changes = table.table_changes(start_snapshot=2, end_snapshot=5)

# Timestamp-based bounds
changes = table.table_changes(
    start_time=datetime.now() - timedelta(hours=1),
    end_time=datetime.now(),
)

# Column projection and predicate pushdown
changes = table.table_changes(
    start_snapshot=2,
    columns=["id", "status"],
    filter_expr="status = 'active'",
)

# ChangeSet provides structured access
changes.inserts()           # only inserted rows
changes.deletes()           # only deleted rows
changes.update_preimages()  # pre-update row state
changes.update_postimages() # post-update row state
changes.summary()           # {"insert": 5, "delete": 2, ...}

# One (old, new) pair per update, ordered by snapshot_id, then rowid.
# A row updated in three snapshots yields three pairs. Only complete pairs
# are returned: with the filter above, an update that changes status keeps
# only one image, so it is left out here and stays in update_preimages() or
# update_postimages().
for old_row, new_row in changes.updates():
    print(f"Row {new_row['id']}: {old_row['status']} -> {new_row['status']}")

# Convenience methods for insert-only or delete-only queries
inserted = table.table_insertions(start_snapshot=2)
deleted = table.table_deletions(start_snapshot=2)
```

`updates()` and DuckLake maintenance: after inlined data is flushed (`ducklake_flush_inlined_data`, `CHECKPOINT`) or files are compacted (`ducklake_merge_adjacent_files`), DuckLake's change feed can misreport earlier updates. When it reports more than one image for a row in one snapshot, `updates()` raises `ValueError`; narrow the range to exclude that snapshot or read the raw changes with `to_arrow()`. Other misreports keep one pre- and one post-image per row and cannot be detected: a pair whose two images are identical in place of the real change, an update reported as a delete plus an insert (missing from `updates()`), and, for a range starting after the maintenance, a delete from a snapshot outside the range. `ducklake_rewrite_data_files` also reports a pair with identical images for every row it moves. A consumer that needs every change across maintenance operations must read all change types from `to_arrow()`.

See [`examples/time_travel/`](examples/time_travel/) and [`examples/table_replication/`](examples/table_replication/) for CDC examples.

### Transactions

Atomic multi-table writes with automatic rollback on error.

```python
with catalog.begin_transaction() as txn:
    orders = txn.load_table("orders")
    items = txn.load_table("order_items")

    orders.append(order_data)
    items.append(items_data)
    # Commits on clean exit; rolls back on exception
```

Transactions do not nest. `begin_transaction()` raises `TransactionAlreadyActiveError` if a transaction is already open on the catalog's connection, whether from another `Transaction` or a raw `BEGIN`. The open transaction is not affected.

See [`examples/multi_table_transaction/`](examples/multi_table_transaction/).

### Table Maintenance

Compaction, snapshot expiration, and file cleanup.

```python
maint = table.maintenance()

maint.compact()                    # merge small files
maint.expire_snapshots(versions=5) # keep last 5 snapshots
maint.rewrite_data_files()         # rewrite files with current sort order
maint.cleanup_files()              # remove unreferenced files
maint.delete_orphaned_files()      # remove orphaned files
maint.checkpoint()                 # full catalog-wide pass (see below)
```

`expire_snapshots(versions=N)` and `expire-snapshots --versions N` keep the newest N snapshots across the whole catalog.
N must be at least 1. If the catalog has N or fewer snapshots, nothing expires.
Use `--dry-run` to preview how many snapshots would expire before removing any history.

`checkpoint()` and the `pyducklake checkpoint` CLI command run DuckLake's `CHECKPOINT` on the whole catalog, not just one table. The steps are: flush inlined data, expire snapshots, merge adjacent files, rewrite data files, clean up old files, delete orphaned files. A table with the per-table option `auto_compact` set to false skips the flush, merge and rewrite steps. The CLI command asks for confirmation on a terminal unless given `--yes`; without `--yes` and with stdin not a terminal (piped or redirected, e.g. `printf 'y\n' |`), it refuses with a usage error (exit code 2). The pass is destructive:

- Snapshots older than the catalog option `expire_older_than` are expired, so time travel to them stops working. This step is skipped when the option is unset.
- Files scheduled for deletion, and unreferenced `.parquet` files under the data path (subdirectories included), are permanently deleted once older than `delete_older_than`. When unset, that is 2 days.
- **Shared data path:** "unreferenced" means not referenced by *this* catalog. The live data files of another DuckLake catalog using the same data path, and other tools' `.parquet` files there, are deleted too. Give each catalog its own data path.
- **`delete_older_than` set too low:** a file written by a transaction that has not committed yet, or still being read by an open reader, can be deleted. Keep it longer than the longest write transaction and the longest read.

Set the options with `catalog.set_option(...)`. `compact()` (CLI `compact`) is the non-destructive alternative.

See [`examples/maintenance/`](examples/maintenance/).

### Encryption

Catalog-level Parquet encryption for data at rest. Keys are auto-generated per file and stored in the catalog metadata.

```python
catalog = Catalog("secure", "meta.duckdb", data_path="./data", encrypted=True)

table = catalog.create_table("pii", schema)
table.append(sensitive_data)

# Reads through the catalog are transparently decrypted
table.scan().to_arrow()

# Raw Parquet files are unreadable without the catalog
```

See [`examples/encrypted_catalog/`](examples/encrypted_catalog/).

### Inspect API

Query table metadata as Arrow tables.

```python
inspect = table.inspect()

inspect.snapshots()                      # snapshot history
inspect.files()                          # data file listing with sizes
inspect.files(snapshot_time="2024-06-01") # files at a point in time
inspect.history()                        # commit history (newest first)
inspect.partitions()                     # partition info
```

## CLI

The `pyducklake` command-line tool provides catalog inspection and maintenance.

```bash
# List tables
pyducklake --uri meta.duckdb list-tables

# Describe a table (schema, partition spec, sort order)
pyducklake --uri meta.duckdb describe users

# Show schema
pyducklake --uri meta.duckdb schema users

# List snapshots
pyducklake --uri meta.duckdb snapshots users

# List data files
pyducklake --uri meta.duckdb files users

# Compact small files
pyducklake --uri meta.duckdb compact users

# Expire old snapshots
pyducklake --uri meta.duckdb expire-snapshots users --versions 5

# JSON output
pyducklake --uri meta.duckdb --output json list-tables

# Show version
pyducklake version
```

## Examples

| Example | Description | Docker |
|---------|-------------|--------|
| [`quickstart/`](examples/quickstart/) | Create catalog, table, write data, read it back | No |
| [`etl_pipeline/`](examples/etl_pipeline/) | Batch loading, upserts, schema evolution, partitioning | No |
| [`time_travel/`](examples/time_travel/) | Historical queries and change data capture | No |
| [`multi_table_transaction/`](examples/multi_table_transaction/) | Atomic multi-table writes with rollback | No |
| [`schema_evolution/`](examples/schema_evolution/) | Add, rename, drop columns and widen types | No |
| [`maintenance/`](examples/maintenance/) | Compaction, snapshot expiration, file cleanup | No |
| [`encrypted_catalog/`](examples/encrypted_catalog/) | Parquet-level encryption for data at rest | No |
| [`postgres_backend/`](examples/postgres_backend/) | PostgreSQL as metadata backend | Yes |
| [`table_replication/`](examples/table_replication/) | CDC-based replication to downstream Ducklakes by team_id | Yes |

Run all local examples:

```bash
just examples
```

Run individual examples:

```bash
just example-quickstart
just example-etl
just example-time-travel
just example-transactions
just example-schema-evolution
just example-maintenance
just example-encryption
just example-postgres          # requires Docker
just example-replication       # requires Docker
```

## API Documentation

Full API documentation is available via pdoc:

```bash
just docs-serve
```

## Development

**Prerequisites:** [uv](https://docs.astral.sh/uv/), [just](https://github.com/casey/just), and [Docker](https://www.docker.com/) (for integration tests).

```bash
just sync              # install dependencies
just test              # unit tests
just test-integration  # integration tests (Docker required)
just ci                # lint + typecheck + test
just fmt               # format code
just typecheck         # mypy + pyright
just typecheck-mypy    # mypy strict
just typecheck-pyright # pyright strict
just audit             # dependency vulnerability scan
just build             # build wheel + sdist
just docs              # generate API docs
```

## Roadmap

- Expand [Hypothesis](https://hypothesis.readthedocs.io/) property-based test coverage

## Contributors

Thanks to everyone who has contributed to pyducklake!

<a href="https://github.com/jghoman/pyducklake/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=jghoman/pyducklake" alt="pyducklake contributors" />
</a>

## License

Apache License 2.0
