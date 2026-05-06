# core/io/snapshots.py
"""
Snapshots define table state.
They reference manifests and schemas.
"""

import json
import traceback
from datetime import datetime, timezone
from pyarrow import fs
from core.fs import resolve_filesystem, resolve_dataset

CURRENT_POINTER = "_current_snapshot.json"
SNAPSHOT_DIR = "_snapshots"
MAX_RETRIES = 5

def _snapshot_path(base: str, snapshot_id: int) -> str:
    return f"{base.rstrip('/')}/{SNAPSHOT_DIR}/snapshot-{snapshot_id:04d}.json"

def read_current_snapshot(table_path):
    filesystem, resolved = resolve_filesystem(table_path)

    try:
        info = filesystem.get_file_info(f"{resolved}/{CURRENT_POINTER}")
        with filesystem.open_input_file(f"{resolved}/{CURRENT_POINTER}") as f:
            return json.loads(f.read().decode()), info.generation
    except Exception:
        return None, None

def commit_snapshot(
    table_path,
    schema_id,
    data_manifests,
    delete_manifests,
    summary,
):
    filesystem, resolved = resolve_dataset(table_path)
    filesystem.create_dir(f"{resolved}/{SNAPSHOT_DIR}", recursive=True)
    current_snapshot_path = f"{resolved}/{CURRENT_POINTER}"

    for attempt in range(MAX_RETRIES):
        current, generation = read_current_snapshot(resolved)
        next_id = (current["snapshot_id"] + 1) if current else 1
        snapshot = {
            "snapshot_id": next_id,
            "parent_snapshot_id": current["snapshot_id"] if current else None,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "schema_id": schema_id,
            "data_manifests": data_manifests,
            "delete_manifests": delete_manifests,
            "summary": summary,
        }

        snapshot_path = f"{resolved}/{SNAPSHOT_DIR}/snapshot-{next_id:04d}.json"
        with filesystem.open_output_stream(snapshot_path) as f:
            f.write(json.dumps(snapshot, indent=2).encode())

        pointer_data = {
            "snapshot_id": next_id,
            "snapshot": snapshot_path,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }

        opts = None
        if generation is not None and isinstance(filesystem, fs.GcsFileSystem):
            opts = fs.FileSystemWriteOptions(if_generation_match=generation)

        try:
            with filesystem.open_output_stream(current_snapshot_path, options=opts) as f:
                f.write(json.dumps(pointer_data, indent=2).encode())
            return
        except Exception as e:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"Failed to commit snapshot after {MAX_RETRIES} attempts: {e}")
            continue

def rollback_to_snapshot(
    table_path: str,
    snapshot_id: int,
):
    filesystem, resolved = resolve_filesystem(table_path)

    snapshot_path = _snapshot_path(resolved, snapshot_id)

    with filesystem.open_output_stream(f"{resolved}/{CURRENT_POINTER}") as f:
        f.write(json.dumps({
            "snapshot_id": snapshot_id,
            "snapshot": snapshot_path,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).encode())
