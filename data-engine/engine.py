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
import hashlib

from core.fs import resolve_dataset, ensure_dir
from core.snapshots import commit_snapshot, read_current_snapshot
from core.manifests.data_manifest import (
    write_data_manifest,
    write_partition_manifest,
    write_partition_index,
    compute_file_hash,
)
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
# FILE NAMING UTILITIES
# =====================================================

def _rename_file_with_hash(filesystem: fs.FileSystem, file_path: str) -> str:
    """
    Rename a data file to use the new format: part-[6hash].parquet.
    If the target name already exists, add a UUID suffix to keep the write unique.
    """
    try:
        file_hash = compute_file_hash(filesystem, file_path)
        hash_suffix = file_hash[-6:]
        directory = os.path.dirname(file_path)
        base_name = f"part-{hash_suffix}.parquet"
        new_file_path = f"{directory.rstrip('/')}/{base_name}"

        if new_file_path == file_path:
            return file_path

        candidate = new_file_path
        counter = 0
        while True:
            try:
                info = filesystem.get_file_info(candidate)
                if info.type == fs.FileType.NotFound:
                    filesystem.move(file_path, candidate)
                    return candidate
            except Exception:
                pass

            counter += 1
            candidate = f"{directory.rstrip('/')}/part-{hash_suffix}-{counter}.parquet"
            if counter > 100:
                break

        filesystem.move(file_path, candidate)
        return candidate
    except Exception as e:
        print(f"Warning: Failed to rename {file_path}: {e}")
        return file_path


def _list_parquet_files(filesystem: fs.FileSystem, root_dir: str) -> list[str]:
    file_paths = []
    try:
        selector = fs.FileSelector(root_dir, recursive=True)
        for info in filesystem.get_file_info(selector):
            if info.type == fs.FileType.File and info.path.endswith('.parquet'):
                file_paths.append(info.path)
    except Exception:
        pass
    return file_paths


def _partition_folder_from_path(file_path: str) -> str | None:
    for part in file_path.split('/'):
        if '=' in part:
            return part
    return None


def _find_data_partitions(filesystem: fs.FileSystem, data_root: str) -> list[str]:
    partition_dirs = set()
    try:
        selector = fs.FileSelector(data_root, recursive=True)
        for info in filesystem.get_file_info(selector):
            if info.type == fs.FileType.File and info.path.endswith('.parquet'):
                partition_dirs.add(os.path.dirname(info.path))
    except Exception:
        pass
    return sorted(partition_dirs)


def _operation_lock_path(table_path: str) -> str:
    return os.path.join(table_path, "_operation.lock.json")


def _write_operation_lock(table_path: str, action: str) -> str:
    filesystem, resolved = resolve_dataset(table_path)
    lock_path = _operation_lock_path(resolved)
    payload = {
        "action": action,
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    with filesystem.open_output_stream(lock_path) as stream:
        stream.write(json.dumps(payload).encode("utf-8"))
    return lock_path


def _clear_operation_lock(table_path: str) -> None:
    try:
        filesystem, resolved = resolve_dataset(table_path)
        lock_path = _operation_lock_path(resolved)
        filesystem.delete_file(lock_path)
    except Exception:
        pass


def _read_operation_lock(table_path: str) -> Optional[dict]:
    try:
        filesystem, resolved = resolve_dataset(table_path)
        lock_path = _operation_lock_path(resolved)
        with filesystem.open_input_file(lock_path) as stream:
            return json.loads(stream.read().decode("utf-8"))
    except Exception:
        return None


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
    _write_operation_lock(resolved, "append")

    try:
        # Get current schema
        current_schema = get_current_schema(resolved)
        if current_schema is None:
            raise RuntimeError("Table not initialized - call create_table() first")

        schema_id = current_schema["schema_id"]

        # Use partition_cols from schema; fall back to parameter for backward compatibility
        partition_cols = current_schema.get("partition_cols", []) or partition_cols or []

        # Cast table to current schema (type widening handled in compaction)
        # Handle both "columns" and "fields" keys for backward compatibility
        columns = current_schema.get("columns") or current_schema.get("fields", [])
        table = table.cast(create_schema(columns))

        # Write partitioned parquet files
        data_files = []
        stats = []

        if partition_cols:
            data_root = f"{resolved}/data"
            before_paths = set(_list_parquet_files(filesystem, data_root))

            # Create a schema for the partition columns
            partition_schema_fields = []
            for col_name in partition_cols:
                for field in table.schema:
                    if field.name == col_name:
                        partition_schema_fields.append(field)
                        break

            partition_schema = pa.schema(partition_schema_fields) if partition_schema_fields else None

            ds.write_dataset(
                data=table,
                base_dir=data_root,
                filesystem=filesystem,
                format="parquet",
                partitioning=ds.partitioning(partition_schema, flavor="hive") if partition_schema else None,
                existing_data_behavior="overwrite_or_ignore",
            )

            written_paths = sorted(set(_list_parquet_files(filesystem, data_root)) - before_paths)

            for file_path in written_paths:
                renamed_file_path = _rename_file_with_hash(filesystem, file_path)
                data_files.append(renamed_file_path)

                parquet_table = pq.read_table(renamed_file_path, filesystem=filesystem)
                stats.append(compute_table_stats(parquet_table, columns=table.schema.names))

        else:
            for batch in table.to_batches():
                file_name = f"data/part-{uuid.uuid4().hex}.parquet"
                file_path = f"{resolved}/{file_name}"
                batch_table = pa.Table.from_batches([batch])
                pq.write_table(batch_table, file_path, filesystem=filesystem)

                # Rename file to use new format: part-yyyy-mm-dd-[6hash].parquet
                renamed_file_path = _rename_file_with_hash(filesystem, file_path)

                data_files.append(renamed_file_path)
                stats.append(compute_table_stats(batch_table, columns=table.schema.names))

        # Load existing data file references from the current snapshot manifests.
        # Track both files and all known hashes for duplicate detection
        existing_files = []
        existing_stats = []
        existing_file_hashes = {}  # Map file path to hash for deduplication
        existing_hashes = set()
        current_snapshot_pointer, _ = read_current_snapshot(resolved)
        current_snapshot = None
        base_manifest_path = None

        if current_snapshot_pointer and current_snapshot_pointer.get("snapshot"):
            try:
                with filesystem.open_input_file(current_snapshot_pointer["snapshot"]) as f:
                    current_snapshot = json.loads(f.read().decode())
            except Exception:
                current_snapshot = None

        def _collect_existing_data_entries(manifest_path: str, seen: set[str]):
            if manifest_path in seen:
                return
            seen.add(manifest_path)

            try:
                with filesystem.open_input_file(manifest_path) as f:
                    manifest_data = json.loads(f.read().decode())
            except Exception:
                return

            files = manifest_data.get("files", [])
            stats = manifest_data.get("stats", [])

            for idx, file_path in enumerate(files):
                if not isinstance(file_path, str):
                    continue

                if file_path.lower().endswith('.json'):
                    _collect_existing_data_entries(file_path, seen)
                    continue

                if not file_path.lower().endswith('.parquet'):
                    continue

                file_stats = stats[idx] if idx < len(stats) else {}
                existing_files.append(file_path)
                existing_stats.append(file_stats)
                if isinstance(file_stats, dict):
                    if "file_hash" in file_stats:
                        existing_file_hashes[file_path] = file_stats["file_hash"]
                        existing_hashes.add(file_stats["file_hash"])
                    compacted_hashes = file_stats.get("compacted_file_hashes")
                    if isinstance(compacted_hashes, list):
                        for h in compacted_hashes:
                            existing_hashes.add(h)

        if current_snapshot and current_snapshot.get("data_manifests"):
            seen_manifests = set()
            for manifest_path in current_snapshot["data_manifests"]:
                if not base_manifest_path:
                    base_manifest_path = manifest_path
                _collect_existing_data_entries(manifest_path, seen_manifests)

        # Check for duplicates in new files and preserve insertion order
        # (existing files first, then new files appended to the end)
        new_files_to_add = []
        new_stats_to_add = []

        for file_path, stat in zip(data_files, stats):
            # If we already have this exact file path, fail early
            if file_path in existing_files:
                raise RuntimeError(f"Duplicate file path detected: {file_path} already exists in manifest")

            # Compute the on-disk hash for the incoming file before we append it
            file_hash = compute_file_hash(filesystem, file_path)
            stat_with_hash = stat.copy() if isinstance(stat, dict) else {}
            stat_with_hash["file_hash"] = file_hash

            if file_hash in existing_hashes:
                original_file = next((f for f, h in existing_file_hashes.items() if h == file_hash), None)
                raise RuntimeError(
                    f"Duplicate data detected (same file hash): file '{file_path}' "
                    f"has identical content to {'existing file ' + original_file if original_file else 'a previously compacted file'}. "
                    f"Hash: {file_hash}"
                )

            new_files_to_add.append(file_path)
            new_stats_to_add.append(stat_with_hash)

        # Combine previous and new data files in insertion order (existing + new appended)
        combined_files = existing_files + new_files_to_add
        combined_stats = existing_stats + new_stats_to_add

        # Write manifests based on partitioning
        data_root = f"{resolved}/data"
        manifest_paths = []

        if partition_cols:
            # PARTITIONED TABLE: Write per-partition manifests and a partition index
            partition_files = {}  # Map partition key → list of files
            partition_stats = {}  # Map partition key → list of stats

            for file_path, stat in zip(combined_files, combined_stats):
                # Extract partition key from path (e.g., "event_date=2025-03-14")
                partition_key = None
                for part in file_path.split('/'):
                    if '=' in part:
                        partition_key = part
                        break

                if partition_key:
                    if partition_key not in partition_files:
                        partition_files[partition_key] = []
                        partition_stats[partition_key] = []
                    partition_files[partition_key].append(file_path)
                    partition_stats[partition_key].append(stat)

            # Write manifest for each partition
            partition_manifests = {}
            for partition_key, files_in_partition in partition_files.items():
                stats_in_partition = partition_stats[partition_key]
                partition_dir = f"{data_root}/{partition_key}"

                partition_manifest_path = write_partition_manifest(
                    partition_dir=partition_dir,
                    files=files_in_partition,
                    stats=stats_in_partition,
                )
                partition_manifests[partition_key] = partition_manifest_path
                manifest_paths.append(partition_manifest_path)

            # Write partition index
            partition_index_path = write_partition_index(
                data_root=data_root,
                partition_manifests=partition_manifests,
            )
            manifest_paths.append(partition_index_path)
            # Also write a root manifest referencing partition manifests for backward compatibility
            manifest_root = f"{data_root}/_manifests"
            filesystem.create_dir(manifest_root, recursive=True)
            root_manifest_path = write_data_manifest(
                files=list(partition_manifests.values()) + [partition_index_path],
                stats=[{}] * (len(partition_manifests) + 1),
                output_path=manifest_root,
            )
            manifest_paths.append(root_manifest_path)
        else:
            # UNPARTITIONED TABLE: Write single manifest as before
            manifest_root = f"{data_root}/_manifests"
            manifest_path = write_data_manifest(
                files=combined_files,
                stats=combined_stats,
                output_path=manifest_root,
            )

            # Move earlier manifest files into an 'old' subfolder
            old_manifest_dir = f"{manifest_root}/old"
            filesystem.create_dir(old_manifest_dir, recursive=True)
            selector = fs.FileSelector(manifest_root, recursive=False)
            for info in filesystem.get_file_info(selector):
                if info.type == fs.FileType.File and info.path != manifest_path and info.path.endswith(".json"):
                    target_path = f"{old_manifest_dir}/{os.path.basename(info.path)}"
                    try:
                        filesystem.move(info.path, target_path)
                    except Exception:
                        continue

            manifest_paths.append(manifest_path)

        # Commit snapshot
        commit_snapshot(
            table_path=resolved,
            schema_id=schema_id,
            data_manifests=manifest_paths,
            delete_manifests=[],
            summary={
                "operation": "append",
                "files_added": len(new_files_to_add),
                "files_skipped": len(data_files) - len(new_files_to_add),
            },
        )
    finally:
        _clear_operation_lock(resolved)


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
    _write_operation_lock(resolved, "delete")

    try:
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
    finally:
        _clear_operation_lock(resolved)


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
    _write_operation_lock(resolved, "compaction")

    try:
        # Get current schema to check for partition columns
        current_schema = get_current_schema(resolved)
        partition_cols = current_schema.get("partition_cols", []) if current_schema else []

        snapshot = None
        current_snapshot_pointer, _ = read_current_snapshot(resolved)
        if current_snapshot_pointer and current_snapshot_pointer.get("snapshot"):
            try:
                with filesystem.open_input_file(current_snapshot_pointer["snapshot"]) as f:
                    snapshot = json.loads(f.read().decode())
            except Exception:
                snapshot = None

        data_root = f"{resolved}/data"

        if partition_cols:
            # For partitioned tables, compact each partition from the latest snapshot's
            # active partition manifests so every partition folder is processed.
            if snapshot is not None:
                manifest_paths = snapshot.get("data_manifests", []) or []
                partition_dirs = []
                for manifest_path in manifest_paths:
                    try:
                        with filesystem.open_input_file(manifest_path) as f:
                            manifest_data = json.loads(f.read().decode())
                        if isinstance(manifest_data.get("partition_manifests"), dict):
                            for partition_key in manifest_data["partition_manifests"].keys():
                                partition_dir = f"{data_root}/{partition_key}"
                                if partition_dir not in partition_dirs:
                                    partition_dirs.append(partition_dir)
                    except Exception:
                        continue

                if partition_dirs:
                    results = []
                    for partition_dir in sorted(partition_dirs):
                        results.append(
                            compact_partition(
                                table_path=resolved,
                                partition_path=partition_dir,
                                target_file_size_mb=target_file_size_mb,
                                snapshot=snapshot,
                            )
                        )
                else:
                    partition_dirs = _find_data_partitions(filesystem, data_root)
                    if partition_dirs:
                        results = []
                        for partition_dir in sorted(partition_dirs):
                            results.append(
                                compact_partition(
                                    table_path=resolved,
                                    partition_path=partition_dir,
                                    target_file_size_mb=target_file_size_mb,
                                    snapshot=snapshot,
                                )
                            )
                    else:
                        raise RuntimeError("No partition manifests found in snapshot")
            else:
                partition_dirs = _find_data_partitions(filesystem, data_root)
                results = []
                for partition_dir in partition_dirs:
                    results.append(
                        compact_partition(
                            table_path=resolved,
                            partition_path=partition_dir,
                            target_file_size_mb=target_file_size_mb,
                            snapshot=snapshot,
                        )
                    )
        else:
            # For non-partitioned tables, compact entire data directory
            results = [
                compact_partition(
                    table_path=resolved,
                    partition_path=data_root,
                    target_file_size_mb=target_file_size_mb,
                    snapshot=snapshot,
                )
            ]

        if not results:
            return

        if partition_cols:
            partition_manifests = {}
            for result in results:
                partition_manifests[result["partition_rel"]] = result["partition_manifest_path"]

            partition_index_path = write_partition_index(
                data_root=data_root,
                partition_manifests=partition_manifests,
            )
            manifest_root = f"{data_root}/_manifests"
            filesystem.create_dir(manifest_root, recursive=True)
            root_manifest_path = write_data_manifest(
                files=list(partition_manifests.values()) + [partition_index_path],
                stats=[{}] * (len(partition_manifests) + 1),
                output_path=manifest_root,
            )
            manifest_paths = list(partition_manifests.values()) + [partition_index_path, root_manifest_path]
        else:
            manifest_paths = [results[0]["partition_manifest_path"]]

        if snapshot is not None:
            commit_snapshot(
                table_path=resolved,
                schema_id=snapshot.get("schema_id"),
                data_manifests=manifest_paths,
                delete_manifests=[],
                summary={
                    "operation": "compaction",
                    "partition_count": len(results),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                },
            )

        for result in results:
            partition_dir = result["partition"]
            compacted_file_path = result["compacted_file_path"]
            old_dir = f"{partition_dir.rstrip('/')}/_old"
            filesystem.create_dir(old_dir, recursive=True)
            try:
                for info in filesystem.get_file_info(fs.FileSelector(partition_dir, recursive=True)):
                    if info.type != fs.FileType.File or not info.path.endswith('.parquet'):
                        continue
                    if info.path == compacted_file_path:
                        continue
                    rel_path = os.path.relpath(info.path, partition_dir)
                    target_path = f"{old_dir.rstrip('/')}/{rel_path}"
                    filesystem.create_dir(os.path.dirname(target_path), recursive=True)
                    filesystem.move(info.path, target_path)
            except Exception:
                continue

        # Cleanup old unreferenced files if enabled
        if cleanup_old_files:
            cleanup_old_parquet_files(table_path, ttl_days=old_file_ttl_days)
    finally:
        _clear_operation_lock(resolved)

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

    # Collect referenced manifests, active file hashes, and compacted source hashes
    referenced_files = set()
    active_file_hashes = set()
    compacted_source_hashes = set()
    for snap, _ in retained_snapshots:
        referenced_files.update(snap.get("data_manifests", []))
        referenced_files.update(snap.get("delete_manifests", []))

        for manifest_path in snap.get("data_manifests", []):
            try:
                manifest_fs, resolved_manifest = resolve_dataset(manifest_path)
                with manifest_fs.open_input_file(resolved_manifest) as f:
                    manifest_data = json.loads(f.read().decode())
                for file_stats in manifest_data.get("stats", []):
                    if isinstance(file_stats, dict):
                        if "file_hash" in file_stats:
                            active_file_hashes.add(file_stats["file_hash"])
                        compacted_hashes = file_stats.get("compacted_file_hashes")
                        if isinstance(compacted_hashes, list):
                            compacted_source_hashes.update(compacted_hashes)
            except Exception:
                continue

    # Move current compacted source files into /old/ immediately, then delete stale files
    data_dir = f"{resolved}/data"
    old_dir = f"{resolved}/old"
    processed_count = 0

    def _old_metadata_path(path: str) -> str:
        return f"{path}.old_meta.json"

    def _write_old_metadata(path: str, moved_at: datetime):
        metadata_path = _old_metadata_path(path)
        try:
            with filesystem.open_output_stream(metadata_path) as f:
                f.write(json.dumps({"moved_at": moved_at.isoformat()}).encode())
        except Exception:
            pass

    def _read_old_metadata(path: str) -> Optional[datetime]:
        metadata_path = _old_metadata_path(path)
        try:
            with filesystem.open_input_file(metadata_path) as f:
                data = json.loads(f.read().decode())
                moved_at = data.get("moved_at")
                if moved_at:
                    return datetime.fromisoformat(moved_at)
        except Exception:
            pass
        return None

    def _move_to_old(path: str):
        rel_path = os.path.relpath(path, resolved)
        target_path = f"{old_dir.rstrip('/')}/{rel_path}"
        target_dir = os.path.dirname(target_path)
        try:
            filesystem.create_dir(target_dir, recursive=True)
            filesystem.move(path, target_path)
            _write_old_metadata(target_path, now)
            return True
        except Exception:
            return False

    # Move compacted source files that are no longer referenced by snapshots
    try:
        for info in filesystem.get_file_info(ds.FileSelector(data_dir, recursive=True)):
            if info.type == fs.FileType.File and info.path.endswith('.parquet'):
                if info.path in referenced_files:
                    continue

                if not compacted_source_hashes:
                    continue

                try:
                    file_hash = compute_file_hash(filesystem, info.path)
                except Exception:
                    continue

                # Keep any file that is still active by hash, even if the path is not referenced.
                if file_hash in active_file_hashes:
                    continue

                if file_hash in compacted_source_hashes:
                    if _move_to_old(info.path):
                        processed_count += 1
    except Exception:
        pass  # Directory might not exist

    # Delete stale files that are already in /old/
    try:
        for info in filesystem.get_file_info(ds.FileSelector(old_dir, recursive=True)):
            if info.type == fs.FileType.File and info.path.endswith('.parquet'):
                if info.path in referenced_files:
                    continue

                moved_at = _read_old_metadata(info.path)
                if moved_at is not None:
                    file_age = moved_at
                else:
                    file_age = datetime.fromtimestamp(info.modification_time, tz=timezone.utc)

                if file_age < ttl_threshold:
                    try:
                        filesystem.delete_file(info.path)
                        metadata_path = _old_metadata_path(info.path)
                        try:
                            filesystem.delete_file(metadata_path)
                        except Exception:
                            pass
                        processed_count += 1
                    except Exception:
                        pass
    except Exception:
        pass  # Directory might not exist

    return processed_count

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