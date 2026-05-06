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

    for attempt in range(MAX_RETRIES):
        try:
            # Read current snapshot with generation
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

            # Write snapshot atomically
            snapshot_path = f"{resolved}/_snapshots/snapshot-{next_id:04d}.json"
            with filesystem.open_output_stream(snapshot_path) as f:
                f.write(json.dumps(snapshot, indent=2).encode())

            # Update current snapshot pointer (with optimistic locking if supported)
            pointer_data = {
                "snapshot_id": next_id,
                "snapshot": snapshot_path,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            
            # For GCS/S3, use conditional writes if available
            if hasattr(filesystem, 'create_file') and generation is not None:
                filesystem.create_file(
                    current_snapshot_path, 
                    json.dumps(pointer_data, indent=2).encode(),
                    metadata={'if_generation_match': generation}
                )
            else:
                # Fallback for local filesystem
                with filesystem.open_output_stream(current_snapshot_path) as f:
                    f.write(json.dumps(pointer_data, indent=2).encode())
            
            return  # Success
            
        except Exception as e:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"Failed to commit snapshot after {MAX_RETRIES} attempts: {e}")
            # Wait and retry
            import time
            time.sleep(0.1 * (2 ** attempt))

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
