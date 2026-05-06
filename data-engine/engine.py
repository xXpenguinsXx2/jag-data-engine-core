"""
Public API for the Data Engine.

This file intentionally exposes a small, opinionated surface:
- create_table
- append
- delete_where
- compact
- vacuum
- read (optional convenience)

Everything else lives in core/.
"""

from typing import List, Optional
from datetime import datetime, timezone
import json
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds
from pyarrow import fs
import os
import uuid

from core.fs import resolve_dataset, ensure_dir
from core.snapshots import commit_snapshot, read_current_snapshot
from core.manifests.data_manifest import write_data_manifest
from core.deletes.predicate import write_predicate_delete, apply_predicate_deletes
from core.deletes.positional import apply_positional_deletes
from core.compaction.compact import compact_partition
from core.schemas import register_schema

from core.schemas.schema import (
    create_schema,
    get_current_schema,
)
from core.utils.stats import compute_table_stats


# =====================================================
# TABLE CREATION
# =====================================================

def create_table(
    table_path: str,
    schema: pa.Schema,
):
    """
    Initialize a new table.

    Creates:
    - schema registry
    - snapshot directory
    - empty snapshot (no data)
    """

    filesystem, resolved = resolve_dataset(table_path)

    ensure_dir(filesystem, resolved)

    # Create base directories
    for subdir in [
        "_schemas",
        "_snapshots",
        "_manifests",
        "_delete_manifests",
        "data",
    ]:
        ensure_dir(filesystem, f"{resolved}/{subdir}")

    if isinstance(schema, pa.Schema):
        schema_definition = {
            "table_name": None,
            "description": None,
            "columns": [
                {
                    "id": idx + 1,
                    "name": field.name,
                    "type": str(field.type),
                    "nullable": field.nullable,
                }
                for idx, field in enumerate(schema)
            ],
        }
    elif isinstance(schema, dict):
        schema_definition = schema
    else:
        raise TypeError("schema must be pyarrow.Schema or dict")

    schema_id = register_schema(
        table_path=resolved,
        schema_definition=schema_definition,
    )

    # Initial empty snapshot
    commit_snapshot(
        table_path=resolved,
        schema_id=schema_id,
        data_manifests=[],
        delete_manifests=[],
        summary={
            "operation": "create_table",
            "created_at": datetime.now(timezone.utc).isoformat(),
        },
    )


# =====================================================
# APPEND DATA
# =====================================================

def append(
    table_path: str,
    table: pa.Table,
    partition_cols: Optional[List[str]] = None,
):
    """
    Append new data to a table (append-only).
    """
    filesystem, resolved = resolve_dataset(table_path)
    partition_cols = partition_cols or []

    # Get current schema
    current_schema = get_current_schema(resolved)
    if current_schema is None:
        raise RuntimeError("Table not initialized - call create_table() first")

    schema_id = current_schema["schema_id"]

    # Cast table to current schema (type widening handled in compaction)
    table = table.cast(pa.schema([
        pa.field(name, pa.type_for_alias(field["type"]))
        for field in current_schema["columns"]
    ]))

    # Write partitioned parquet files
    data_files = []
    stats = []

    if partition_cols:
        ds.write_dataset(
            data=table,
            base_dir=f"{resolved}/data",
            filesystem=filesystem,
            format="parquet",
            partitioning=ds.partitioning(partition_cols, flavor="hive"),
            existing_data_behavior="overwrite_or_ignore",
        )

        selector = fs.FileSelector(f"{resolved}/data", recursive=True)
        for info in filesystem.get_file_info(selector):
            if info.type == fs.FileType.File and info.path.endswith(".parquet"):
                data_files.append(info.path)

        for file_path in data_files:
            parquet_table = pq.read_table(file_path, filesystem=filesystem)
            stats.append(compute_table_stats(parquet_table, columns=table.schema.names))
    else:
        for batch in table.to_batches():
            file_name = f"data/part-{uuid.uuid4().hex}.parquet"
            file_path = f"{resolved}/{file_name}"
            pq.write_table(pa.Table.from_batches([batch]), file_path, filesystem=filesystem)
            data_files.append(file_path)
            stats.append(compute_table_stats(pa.Table.from_batches([batch]), columns=table.schema.names))

    # Write data manifest
    manifest_path = write_data_manifest(
        files=data_files,
        stats=stats,
        output_path=f"{resolved}/_manifests",
    )

    # Commit snapshot
    commit_snapshot(
        table_path=resolved,
        schema_id=schema_id,
        data_manifests=[manifest_path],
        delete_manifests=[],
        summary={
            "operation": "append",
            "files_added": len(data_files),
        },
    )


# =====================================================
# DELETE (PREDICATE)
# =====================================================

def delete_where(
    table_path: str,
    column: str,
    op: str,
    value,
):
    """
    Logical DELETE WHERE <predicate>.
    """

    filesystem, resolved = resolve_dataset(table_path)

    # For now, predicate deletes are table-level
    delete_file = write_predicate_delete(
        table_path=resolved,
        column=column,
        op=op,
        value=value,
    )

    current_schema = get_current_schema(resolved)
    if not current_schema:
        raise RuntimeError("Table schema not found")

    commit_snapshot(
        table_path=resolved,
        schema_id=current_schema["schema_id"],
        data_manifests=[],
        delete_manifests=[delete_file],
        summary={
            "operation": "delete_where",
            "predicate": f"{column} {op} {value}",
        },
    )


# =====================================================
# COMPACTION
# =====================================================

def compact(table_path: str):
    """
    Run compaction across all partitions.
    """

    filesystem, resolved = resolve_dataset(table_path)

    # In v1, compact entire table as one partition
    compact_partition(
        table_path=resolved,
        partition_path=f"{resolved}/data",
    )

# =====================================================
# VACUUM
# =====================================================

def vacuum(
    table_path: str,
    retain_last_n_snapshots: int = 3,
):
    """
    Remove unreferenced files.
    Safety: Keeps last N snapshots, never deletes files referenced by live snapshots.
    """
    filesystem, resolved = resolve_dataset(table_path)

    # Collect all snapshots
    snapshots = []
    snap_dir = f"{resolved}/_snapshots"
    try:
        for info in filesystem.get_file_info(ds.FileSelector(snap_dir)):
            if info.type == fs.FileType.File and info.path.endswith('.json'):
                with filesystem.open_input_file(info.path) as f:
                    snap = json.loads(f.read().decode())
                    snapshots.append(snap)
    except Exception:
        pass  # No snapshots yet

    if not snapshots:
        return

    # Sort by ID, retain last N
    snapshots.sort(key=lambda s: s["snapshot_id"])
    retained = snapshots[-retain_last_n_snapshots:]

    # Collect referenced files
    referenced_files = set()
    for snap in retained:
        referenced_files.update(snap.get("data_manifests", []))
        referenced_files.update(snap.get("delete_manifests", []))

    # Walk data directory and delete unreferenced
    data_dir = f"{resolved}/data"
    try:
        for info in filesystem.get_file_info(ds.FileSelector(data_dir, recursive=True)):
            if info.type == fs.FileType.File and info.path not in referenced_files:
                filesystem.delete_file(info.path)
    except Exception:
        pass  # Directory might not exist


# =====================================================
# READ (CONVENIENCE)
# =====================================================

def read(table_path: str, snapshot_id: Optional[int] = None) -> pa.Table:
    """
    Convenience read for testing / GUI. Snapshot-aware.
    """
    filesystem, resolved = resolve_dataset(table_path)

    # Get snapshot
    if snapshot_id:
        snap_path = f"{resolved}/_snapshots/snapshot-{snapshot_id:04d}.json"
        with filesystem.open_input_file(snap_path) as f:
            snapshot = json.loads(f.read().decode())
    else:
        current_pointer, _ = read_current_snapshot(resolved)
        if current_pointer is None:
            return pa.table({})  # Empty table
        snapshot_path = current_pointer["snapshot"]
        with filesystem.open_input_file(snapshot_path) as f:
            snapshot = json.loads(f.read().decode())

    # Read data manifests
    tables = []
    for manifest_path in snapshot.get("data_manifests", []):
        table = read_manifest_files(manifest_path)
        tables.append(table)

    if not tables:
        return pa.table({})

    # Concatenate and apply deletes
    table = pa.concat_tables(tables)
    table = apply_predicate_deletes(table, snapshot.get("delete_manifests", []))
    table = apply_positional_deletes(table, snapshot.get("delete_manifests", []))

    return table