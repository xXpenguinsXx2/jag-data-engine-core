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
from datetime import datetime, timezone, timedelta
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


def _normalize_column_name(field: dict) -> str:
    return field.get("name") or field.get("column_name") or field.get("columnName")


# =====================================================
# TABLE CREATION
# =====================================================

def create_table(
    table_path: str,
    schema: pa.Schema,
    partition_cols: Optional[List[str]] = None,
):
    """
    Initialize a new table.

    Creates:
    - schema registry
    - snapshot directory
    - empty snapshot (no data)
    
    Parameters
    ----------
    table_path : str
        Path to the table directory
    schema : pa.Schema
        PyArrow schema or dict with column definitions
    partition_cols : Optional[List[str]]
        Columns to partition by (Hive-style partitioning).
        When appending data, will create date=YYYY-MM-DD style folders.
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
            "partition_cols": partition_cols or [],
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
        if "partition_cols" not in schema_definition:
            schema_definition["partition_cols"] = partition_cols or []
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
    table = table.cast(create_schema(current_schema["columns"]))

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
        partition_stats = {}  # Track stats by partition folder

        for info in filesystem.get_file_info(selector):
            if info.type == fs.FileType.File and info.path.endswith(".parquet"):
                data_files.append(info.path)
                parquet_table = pq.read_table(info.path, filesystem=filesystem)
                file_stats = compute_table_stats(parquet_table, columns=table.schema.names)
                stats.append(file_stats)

                # Extract partition folder from path (e.g., ".../data/event_date=2025-03-14/...")
                path_parts = info.path.split("/")
                partition_folder = None
                for part in path_parts:
                    if "=" in part:  # Hive-style partition
                        partition_folder = part
                        break

                if partition_folder:
                    if partition_folder not in partition_stats:
                        partition_stats[partition_folder] = {
                            "record_count": 0,
                            "files": []
                        }
                    partition_stats[partition_folder]["record_count"] += file_stats.get("record_count", 0)
                    partition_stats[partition_folder]["files"].append(info.path)

        # Add partition-level aggregation to manifest metadata
        stats.append({
            "partition_summary": partition_stats
        })
    else:
        for batch in table.to_batches():
            file_name = f"data/part-{uuid.uuid4().hex}.parquet"
            file_path = f"{resolved}/{file_name}"
            batch_table = pa.Table.from_batches([batch])
            pq.write_table(batch_table, file_path, filesystem=filesystem)
            data_files.append(file_path)
            stats.append(compute_table_stats(batch_table, columns=table.schema.names))

    # Load existing data file references from the current snapshot manifests.
    existing_files = []
    existing_stats = []
    current_snapshot_pointer, _ = read_current_snapshot(resolved)
    current_snapshot = None
    base_manifest_path = None

    if current_snapshot_pointer and current_snapshot_pointer.get("snapshot"):
        try:
            with filesystem.open_input_file(current_snapshot_pointer["snapshot"]) as f:
                current_snapshot = json.loads(f.read().decode())
        except Exception:
            current_snapshot = None

    if current_snapshot and current_snapshot.get("data_manifests"):
        for manifest_path in current_snapshot["data_manifests"]:
            if not base_manifest_path:
                base_manifest_path = manifest_path
            try:
                with filesystem.open_input_file(manifest_path) as f:
                    manifest_data = json.loads(f.read().decode())
                for file_path, file_stats in zip(manifest_data.get("files", []), manifest_data.get("stats", [])):
                    existing_files.append(file_path)
                    existing_stats.append(file_stats)
            except Exception:
                continue

    # Combine previous and new data files into one manifest
    file_to_stats = {file_path: stat for file_path, stat in zip(existing_files, existing_stats)}
    for file_path, stat in zip(data_files, stats):
        file_to_stats[file_path] = stat

    combined_files = sorted(file_to_stats.keys())
    combined_stats = [file_to_stats[file_path] for file_path in combined_files]

    # Always write a fresh cumulative manifest on append.
    manifest_path = write_data_manifest(
        files=combined_files,
        stats=combined_stats,
        output_path=f"{resolved}/_manifests",
    )

    # Move earlier manifest files into an 'old' subfolder so the newest manifest remains easy to identify.
    old_manifest_dir = f"{resolved}/_manifests/old"
    filesystem.create_dir(old_manifest_dir, recursive=True)
    selector = fs.FileSelector(f"{resolved}/_manifests", recursive=False)
    for info in filesystem.get_file_info(selector):
        if info.type == fs.FileType.File and info.path != manifest_path and info.path.endswith(".json"):
            target_path = f"{old_manifest_dir}/{os.path.basename(info.path)}"
            try:
                filesystem.move(info.path, target_path)
            except Exception:
                continue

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

def compact(table_path: str, target_file_size_mb: Optional[int] = None, cleanup_old_files: bool = True, old_file_ttl_days: int = 7):
    """
    Run compaction across all partitions.
    
    Parameters
    ----------
    table_path : str
        Path to the table directory
    target_file_size_mb : Optional[int]
        Target file size in MB for compacted output. If provided, files will be
        optimized to be close to this size. Default is None (no optimization).
    cleanup_old_files : bool
        If True, remove old parquet files no longer referenced by active snapshots
        that are older than old_file_ttl_days. Default is True.
    old_file_ttl_days : int
        Number of days to retain old files before cleanup. Default is 7 days.
    """

    filesystem, resolved = resolve_dataset(table_path)

    # In v1, compact entire table as one partition
    compact_partition(
        table_path=resolved,
        partition_path=f"{resolved}/data",
        target_file_size_mb=target_file_size_mb,
    )
    
    # Cleanup old unreferenced files if enabled
    if cleanup_old_files:
        cleanup_old_parquet_files(table_path, ttl_days=old_file_ttl_days)

# =====================================================
# VACUUM
# =====================================================

def cleanup_old_parquet_files(
    table_path: str,
    ttl_days: int = 7,
    retain_last_n_snapshots: int = 3,
):
    """
    Remove old unreferenced parquet files based on TTL and snapshot retention.
    
    Parameters
    ----------
    table_path : str
        Path to the table directory
    ttl_days : int
        Days to keep files after they become unreferenced (default 7 days)
    retain_last_n_snapshots : int
        Minimum number of recent snapshots to keep (default 3)
    """
    filesystem, resolved = resolve_dataset(table_path)
    now = datetime.now(timezone.utc)
    ttl_threshold = now - timedelta(days=ttl_days)

    # Collect all snapshots
    snapshots = []
    snap_dir = f"{resolved}/_snapshots"
    try:
        for info in filesystem.get_file_info(ds.FileSelector(snap_dir)):
            if info.type == fs.FileType.File and info.path.endswith('.json'):
                with filesystem.open_input_file(info.path) as f:
                    snap = json.loads(f.read().decode())
                    snapshots.append((snap, info.modification_time))
    except Exception:
        return  # No snapshots yet

    if not snapshots:
        return

    # Sort by snapshot ID, keep last N snapshots regardless of TTL
    snapshots.sort(key=lambda x: x[0]["snapshot_id"])
    retained_snapshots = snapshots[-retain_last_n_snapshots:]

    # Collect referenced files from retained snapshots
    referenced_files = set()
    for snap, _ in retained_snapshots:
        referenced_files.update(snap.get("data_manifests", []))
        referenced_files.update(snap.get("delete_manifests", []))

    # Find old unreferenced files and delete them
    data_dir = f"{resolved}/data"
    deleted_count = 0
    try:
        for info in filesystem.get_file_info(ds.FileSelector(data_dir, recursive=True)):
            if info.type == fs.FileType.File and info.path.endswith('.parquet'):
                # Skip if file is referenced by active snapshots
                if info.path in referenced_files:
                    continue

                # Check if file is old enough to delete
                file_mod_time = datetime.fromtimestamp(info.modification_time, tz=timezone.utc)
                if file_mod_time < ttl_threshold:
                    try:
                        filesystem.delete_file(info.path)
                        deleted_count += 1
                    except Exception:
                        pass  # Continue if deletion fails
    except Exception:
        pass  # Directory might not exist

    return deleted_count

def vacuum(
    table_path: str,
    retain_last_n_snapshots: int = 3,
    cleanup_ttl_days: int = 7,
):
    """
    Remove unreferenced files and old expired files based on TTL.
    Safety: Keeps last N snapshots, never deletes files referenced by live snapshots.
    
    Parameters
    ----------
    table_path : str
        Path to the table directory
    retain_last_n_snapshots : int
        Number of recent snapshots to retain (default 3)
    cleanup_ttl_days : int
        Days to keep unreferenced files before deletion (default 7 days)
    """
    # Delegate to cleanup function with TTL support
    deleted = cleanup_old_parquet_files(
        table_path=table_path,
        ttl_days=cleanup_ttl_days,
        retain_last_n_snapshots=retain_last_n_snapshots,
    )
    return deleted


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