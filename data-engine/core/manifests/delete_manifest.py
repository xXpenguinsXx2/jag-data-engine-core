# core/manifests/delete_manifest.py

"""
Delete manifests track delete files for a partition.
They are append-only and updated via optimistic locking.
"""

import json
from datetime import datetime, timezone
from typing import Tuple, Optional
from pyarrow import fs

from core.fs import resolve_dataset

MANIFEST_NAME = "_delete_manifest.json"
MAX_RETRIES = 5


def read_delete_manifest(
    partition_path: str,
) -> Tuple[Optional[dict], Optional[int]]:
    """
    Read the current delete manifest for a partition.
    Returns (manifest, generation).
    """
    filesystem, resolved = resolve_dataset(partition_path)
    path = f"{resolved}/{MANIFEST_NAME}"

    try:
        info = filesystem.get_file_info(path)
        with filesystem.open_input_file(path) as f:
            generation = getattr(info, 'generation', None)
            return json.loads(f.read().decode()), generation
    except Exception:
        return None, None


def update_delete_manifest(
    partition_path: str,
    position_files: list[str] | None = None,
    predicate_files: list[str] | None = None,
):
    """
    Atomically update the delete manifest (optimistic locking).
    """
    filesystem, resolved = resolve_dataset(partition_path)

    position_files = position_files or []
    predicate_files = predicate_files or []

    for _ in range(MAX_RETRIES):
        current, generation = read_delete_manifest(resolved)

        manifest = {
            "version": (current["version"] + 1) if current else 1,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "position_deletes": sorted(
                set((current or {}).get("position_deletes", [])) | set(position_files)
            ),
            "predicate_deletes": sorted(
                set((current or {}).get("predicate_deletes", [])) | set(predicate_files)
            ),
        }

        opts = None
        if generation is not None:
            opts = fs.FileSystemWriteOptions(
                if_generation_match=generation
            )

        try:
            with filesystem.open_output_stream(
                f"{resolved}/{MANIFEST_NAME}",
                options=opts,
            ) as f:
                f.write(json.dumps(manifest, indent=2).encode())
            return
        except Exception:
            continue

    raise RuntimeError("Failed to update delete manifest")
