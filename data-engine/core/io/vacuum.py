# core/io/vacuum.py
from core.fs import resolve_filesystem
from core.manifests.data_manifest import read_pointer
from datetime import datetime, timedelta
from pyarrow import fs
import json


MANIFEST_DIR = "_manifests"
PARQUET_SUFFIX = ".parquet"


def vacuum(
    table_path: str,
    *,
    retention_hours: int = 168,
    dry_run: bool = False,
) -> dict:
    """
    Remove unreferenced manifests and data files.

    Returns stats about deleted files.
    """
    filesystem, resolved = resolve_filesystem(table_path)
    cutoff = datetime.utcnow() - timedelta(hours=retention_hours)

    deleted_manifests = []
    deleted_data_files = []

    # -------------------------
    # Load current pointer
    # -------------------------
    pointer, _ = read_pointer(resolved)
    if not pointer:
        return {}

    current_manifest_path = pointer["manifest"]

    # -------------------------
    # List all manifests
    # -------------------------
    manifest_selector = fs.FileSelector(
        f"{resolved.rstrip('/')}/{MANIFEST_DIR}",
        recursive=False,
    )

    manifest_infos = filesystem.get_file_info(manifest_selector)

    retained_manifests = set()
    referenced_files = set()

    for info in manifest_infos:
        if not info.is_file:
            continue

        with filesystem.open_input_file(info.path) as f:
            manifest = json.loads(f.read().decode())

        created_at = datetime.fromisoformat(manifest["created_at"])

        if (
            info.path == current_manifest_path
            or created_at >= cutoff
        ):
            retained_manifests.add(info.path)
            referenced_files.update(manifest["files"])

    # -------------------------
    # Delete old manifests
    # -------------------------
    for info in manifest_infos:
        if info.path not in retained_manifests:
            if not dry_run:
                filesystem.delete_file(info.path)
            deleted_manifests.append(info.path)

    # -------------------------
    # Find all parquet files
    # -------------------------
    data_selector = fs.FileSelector(resolved, recursive=True)
    data_infos = filesystem.get_file_info(data_selector)

    for info in data_infos:
        if (
            info.is_file
            and info.path.endswith(PARQUET_SUFFIX)
            and info.path not in referenced_files
            and datetime.fromtimestamp(info.mtime) < cutoff
        ):
            if not dry_run:
                filesystem.delete_file(info.path)
            deleted_data_files.append(info.path)

    return {
        "deleted_manifests": deleted_manifests,
        "deleted_data_files": deleted_data_files,
    }
