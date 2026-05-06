# core/io/writer.py
import pyarrow.dataset as ds
import pyarrow as pa
from pyarrow import fs
from core.fs import resolve_filesystem
from typing import List
from datetime import datetime, timedelta
import json
from core.manifests.data_manifest import read_manifest, write_manifest
from pyarrow import fs as arrow_fs


LOCK_FILENAME = "_compaction_lock"
LOCK_TTL_MINUTES = 30


# -------------------------
# Append-only dataset writer
# -------------------------

def append_dataset(
    table: pa.Table,
    path: str,
    *,
    partition_by: List[str],
) -> None:
    filesystem, resolved_path = resolve_filesystem(path)

    ds.write_dataset(
        data=table,
        base_dir=resolved_path,
        filesystem=filesystem,
        format="parquet",
        partitioning=ds.partitioning(
            partition_by,
            flavor="hive",
        ),
        existing_data_behavior="overwrite_or_ignore",
    )

    # Update manifest
    files = _list_data_files(filesystem, resolved_path)
    write_manifest(resolved_path, files)



# -------------------------
# Lock helpers
# -------------------------

def _lock_path(partition_path: str) -> str:
    return f"{partition_path.rstrip('/')}/{LOCK_FILENAME}"


def _now_utc() -> datetime:
    return datetime.utcnow()


def _read_lock(
    filesystem: fs.FileSystem,
    path: str,
) -> dict | None:
    try:
        with filesystem.open_input_file(path) as f:
            return json.loads(f.read().decode("utf-8"))
    except Exception:
        return None


def _write_lock(
    filesystem: fs.FileSystem,
    path: str,
    payload: dict,
) -> None:
    with filesystem.open_output_stream(path) as f:
        f.write(json.dumps(payload).encode("utf-8"))


def _delete_lock(
    filesystem: fs.FileSystem,
    path: str,
) -> None:
    try:
        filesystem.delete_file(path)
    except Exception:
        pass  # Lock might not exist


def _lock_expired(lock: dict) -> bool:
    ts = datetime.fromisoformat(lock["created_at"])
    return _now_utc() - ts > timedelta(minutes=LOCK_TTL_MINUTES)


def acquire_lock(
    filesystem: fs.FileSystem,
    partition_path: str,
) -> bool:
    """
    Best-effort lock acquisition.
    """
    lock_path = _lock_path(partition_path)

    try:
        # Try to create lock optimistically
        payload = {
            "created_at": _now_utc().isoformat(),
        }
        _write_lock(filesystem, lock_path, payload)
        return True
    except Exception:
        # Lock exists — check expiration
        lock = _read_lock(filesystem, lock_path)
        if lock and _lock_expired(lock):
            _delete_lock(filesystem, lock_path)
            _write_lock(filesystem, lock_path, payload)
            return True

    return False


def release_lock(
    filesystem: fs.FileSystem,
    partition_path: str,
) -> None:
    _delete_lock(filesystem, _lock_path(partition_path))


# -------------------------
# Compaction
# -------------------------

def compact_partition(
    partition_path: str,
    *,
    target_file_size_mb: int = 256,
) -> None:
    filesystem, resolved_path = resolve_filesystem(partition_path)

    if not acquire_lock(filesystem, resolved_path):
        # Someone else is compacting
        return

    try:
        dataset = ds.dataset(
            resolved_path,
            filesystem=filesystem,
            format="parquet",
        )

        table = dataset.to_table()

        # Rewrite into fewer files
        ds.write_dataset(
            data=table,
            base_dir=resolved_path,
            filesystem=filesystem,
            format="parquet",
            existing_data_behavior="overwrite",
            max_rows_per_file=_rows_for_target_size(
                table,
                target_file_size_mb,
            ),
        )

    finally:
        release_lock(filesystem, resolved_path)


# -------------------------
# Selective compaction
# -------------------------

def list_files(
    filesystem: fs.FileSystem,
    path: str,
) -> List[str]:
    selector = fs.FileSelector(path, recursive=False)
    infos = filesystem.get_file_info(selector)
    return [
        info.path
        for info in infos
        if info.is_file and not info.path.endswith(LOCK_FILENAME)
    ]


def compact_if_needed(
    partition_path: str,
    *,
    max_files: int = 10,
) -> None:
    filesystem, resolved_path = resolve_filesystem(partition_path)

    files = list_files(filesystem, resolved_path)

    if len(files) > max_files:
        compact_partition(partition_path)


# -------------------------
# Helpers
# -------------------------

def _rows_for_target_size(
    table: pa.Table,
    target_file_size_mb: int,
) -> int:
    total_bytes = table.nbytes
    total_mb = max(total_bytes / (1024 * 1024), 1)

    rows_per_mb = table.num_rows / total_mb
    return int(rows_per_mb * target_file_size_mb)

def _list_data_files(
    filesystem: arrow_fs.FileSystem,
    path: str,
) -> list[str]:
    selector = arrow_fs.FileSelector(path, recursive=True)
    infos = filesystem.get_file_info(selector)

    return [
        info.path
        for info in infos
        if info.is_file
        and info.path.endswith(".parquet")
    ]

def find_matching_positions(
    target: pa.Table,
    source: pa.Table,
    keys: list[str],
) -> dict[int, int]:
    """
    Returns: {target_row_index: source_row_index}
    """
    joined = target.join(
        source,
        keys=keys,
        join_type="inner",
        suffix="_src",
    )

    matches = {}
    for row in joined.to_pylist():
        matches[row["_rowid"]] = row["_rowid_src"]

    return matches

def with_row_positions(table: pa.Table) -> pa.Table:
    return table.append_column(
        "_rowid",
        pa.array(range(table.num_rows), type=pa.int64()),
    )

def merge_partition(
    partition_path: str,
    source: pa.Table,
    keys: list[str],
):
    filesystem, resolved = resolve_filesystem(partition_path)

    # 1. Read partition data
    manifest, _ = read_partition_manifest(resolved)
    if not manifest:
        return

    delete_entries = []
    new_rows = []

    for file_path in manifest["files"]:
        table = read_parquet(file_path, filesystem)
        table = with_row_positions(table)

        matches = find_matching_positions(
            table.drop(["_rowid"]),
            source,
            keys,
        )

        for target_pos, source_pos in matches.items():
            delete_entries.append((file_path, target_pos))

        unmatched = source.drop(source_pos for source_pos in matches.values())
        new_rows.append(unmatched)

    # 2. Write deletes
    write_position_deletes(
        partition_path,
        delete_entries,
    )

    # 3. Append new rows
    if new_rows:
        append_table = pa.concat_tables(new_rows)
        write_and_register_data(
            partition_path,
            append_table,
        )

"""
All writes create new files and manifests.
"""

def append(table_path, pa_table, partition_values):
    data_files = write_parquet_files(...)
    manifest = write_data_manifest(...)
    commit_snapshot(...)