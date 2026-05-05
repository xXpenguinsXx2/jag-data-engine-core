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
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import os
import uuid

from core.fs import resolve_dataset, ensure_dir
from core.snapshots import commit_snapshot, read_current_snapshot
from core.manifests.data_manifest import write_data_manifest
from core.deletes.predicate import write_predicate_delete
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

    schema_id = register_schema(
    table_path=resolved,
    schema_definition=schema,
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

    schema = get_current_schema(resolved)
    print(resolved)
    print(schema)

    if schema is None or b"schema_id" not in schema.metadata:
        schema_id = uuid.uuid4().hex

    if table.schema is None:
            schema = table.schema.with_metadata({b"schema_id": schema_id.encode(),})
    else:
        schema_id = schema.metadata[b"schema_id"].decode()
        table = table.cast(schema) 
    # Align schema (type widening handled elsewhere)

    # Partition using pyarrow.dataset
    dataset = ds.dataset(table)
    partitions = dataset.to_table().group_by(partition_cols).aggregate([])

    data_files = []
    stats = []

    for batch in table.to_batches():
        file_name = f"data/part-{uuid.uuid4().hex}.parquet"
        file_path = f"{resolved}/{file_name}"

        pq.write_table(pa.Table.from_batches([batch]), file_path, filesystem=filesystem)

        data_files.append(file_path)
        stats.append(
            compute_table_stats(
            pa.Table.from_batches([batch]),
            columns=schema.names,
            )
        )
    manifest_path = write_data_manifest(
        files=data_files,
        stats=stats,
        output_path=resolved,
    )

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

    commit_snapshot(
        table_path=resolved,
        schema_id=get_current_schema(resolved).metadata[b"schema_id"],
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

    Safety:
    - Keeps last N snapshots
    - Never deletes files referenced by live snapshots
    """

    filesystem, resolved = resolve_dataset(table_path)

    snapshots = []
    snap_dir = f"{resolved}/_snapshots"

    for info in filesystem.get_file_info(ds.FileSelector(snap_dir)):
        with filesystem.open_input_file(info.path) as f:
            snapshots.append(f.read().decode())

    snapshots = sorted(snapshots, key=lambda s: s["snapshot_id"])
    retained = snapshots[-retain_last_n_snapshots:]

    referenced_files = set()
    for snap in retained:
        referenced_files.update(snap["data_manifests"])
        referenced_files.update(snap["delete_manifests"])

    # Walk data directory
    data_dir = f"{resolved}/data"
    for info in filesystem.get_file_info(ds.FileSelector(data_dir, recursive=True)):
        if info.path not in referenced_files:
            filesystem.delete_file(info.path)


# =====================================================
# READ (CONVENIENCE)
# =====================================================

def read(table_path: str, snapshot_id: Optional[int] = None) -> pa.Table:
    """
    Convenience read for testing / GUI.
    Snapshot-aware.
    """

    filesystem, resolved = resolve_dataset(table_path)

    if snapshot_id:
        snap_path = f"{resolved}/_snapshots/snapshot-{snapshot_id:04d}.json"
    else:
        snap, _ = read_current_snapshot(resolved)
        snap_path = snap["snapshot"]

    dataset = ds.data
