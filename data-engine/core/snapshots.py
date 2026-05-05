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

CURRENT = "_current_snapshot"
SNAPSHOT_DIR = "_snapshots"
MAX_RETRIES = 5

def _snapshot_path(base: str, snapshot_id: int) -> str:
    return f"{base.rstrip('/')}/{SNAPSHOT_DIR}/snapshot-{snapshot_id:04d}.json"

def read_current_snapshot(table_path):
    filesystem, resolved = resolve_filesystem(table_path)

    try:
        info = filesystem.get_file_info(f"{resolved}/{CURRENT}")
        with filesystem.open_input_file(f"{resolved}/{CURRENT}") as f:
            return json.loads(f.read()), info.generation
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
    current_snapshot_path = f"{resolved}/_current_snapshot.json"

    info = filesystem.get_file_info(current_snapshot_path)

    # -------------------------------------------------
    # Bootstrap snapshot
    # -------------------------------------------------
    if info.type == fs.FileType.NotFound:

        new_snapshot = {}

        with filesystem.open_output_stream(current_snapshot_path) as f:
            f.write(json.dumps(new_snapshot, indent=2).encode())
        return

    # -------------------------------------------------
    # Optimistic locking
    # -------------------------------------------------
    for _ in range(MAX_RETRIES):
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

        #print(current, generation)
        snapshot_path = f"{resolved}/{SNAPSHOT_DIR}/snapshot-{next_id:04d}.json"
        tmp_snapshot_path = snapshot_path + ".tmp"
        current_tmp = f"{resolved}/{CURRENT}.tmp"
        try:
            with filesystem.open_output_stream(tmp_snapshot_path) as f:
                f.write(json.dumps(snapshot, indent=2).encode())
            
            print(tmp_snapshot_path, snapshot_path)
            filesystem.move(tmp_snapshot_path, snapshot_path)
        except Exception:
            traceback.print_exc()
            raise

        try:
            with filesystem.open_output_stream(current_tmp) as f:
                f.write(json.dumps(snapshot, indent=2).encode())
            
            print(current_tmp, current_snapshot_path)
            filesystem.move(current_tmp, current_snapshot_path)
        except Exception:
            traceback.print_exc()
            raise

        return

    raise RuntimeError("Snapshot commit failed")

def rollback_to_snapshot(
    table_path: str,
    snapshot_id: int,
):
    filesystem, resolved = resolve_filesystem(table_path)

    snapshot_path = _snapshot_path(resolved, snapshot_id)

    with filesystem.open_output_stream(f"{resolved}/{CURRENT}") as f:
        f.write(json.dumps({
            "snapshot_id": snapshot_id,
            "snapshot": snapshot_path,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).encode())
