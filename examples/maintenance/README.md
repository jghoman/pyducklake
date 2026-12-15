# Table Maintenance

Demonstrates compaction, snapshot expiration, and file cleanup.

## What it demonstrates

- Writing many small batches (creating small files)
- Inspecting file and snapshot metadata
- `compact()` — merging small files into larger ones
- `expire_snapshots()` — removing old snapshots
- `cleanup_files()` — deleting files scheduled for removal
- `delete_orphaned_files()` — removing untracked files
- `checkpoint()` — DuckLake's full catalog-wide maintenance pass. Destructive: it permanently deletes unreferenced `.parquet` files under the data path older than `delete_older_than` (default 2 days), including another catalog's live files if the data path is shared, and files of uncommitted writes or open reads if `delete_older_than` is set too low. See the main README.
- Verifying data integrity after maintenance

## Prerequisites

- pyducklake installed

## Run

```bash
uv run python examples/maintenance/maintenance.py
```
