# core/io/partition_manifest.py
from core.fs import resolve_filesystem
from core.utils.stats import merge_stats
from datetime import datetime, timezone
from pyarrow import fs
import json
from typing import List, Tuple, Dict

PARTITION_MANIFEST = "_partition_manifest.json"
MAX_RETRIES = 5


def _manifest_path(partition_path: str) -> str:
    return f"{partition_path.rstrip('/')}/{PARTITION_MANIFEST}"


def read_partition_manifest(
    partition_path: str,
) -> Tuple[dict | None, int | None]:
    filesystem, resolved = resolve_filesystem(partition_path)
    path = _manifest_path(resolved)

    try:
        info = filesystem.get_file_info(path)
        with filesystem.open_input_file(path) as f:
            payload = json.loads(f.read().decode())
        generation = getattr(info, 'generation', None)
        return payload, generation
    except Exception:
        return None, None


def _write_manifest_cas(
    filesystem: fs.FileSystem,
    path: str,
    payload: dict,
    expected_generation: int | None,
) -> None:
    opts = None
    if isinstance(filesystem, fs.GcsFileSystem) and expected_generation is not None:
        opts = fs.FileSystemWriteOptions(
            if_generation_match=expected_generation
        )

    with filesystem.open_output_stream(path, options=opts) as f:
        f.write(json.dumps(payload, indent=2).encode())


def update_partition_manifest(
    partition_path: str,
    new_files: List[str],
    incoming_stats: Dict[str, dict],
) -> None:
    filesystem, resolved = resolve_filesystem(partition_path)
    path = _manifest_path(resolved)

    for _ in range(MAX_RETRIES):
        current, generation = read_partition_manifest(resolved)

        next_version = (current["version"] + 1) if current else 1
        existing_files = set(current["files"]) if current else set()
        existing_stats = current.get("stats") if current else None

        merged_stats = merge_stats(existing_stats, incoming_stats)

        payload = {
            "version": next_version,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "files": sorted(existing_files | set(new_files)),
            "stats": merged_stats,
        }

        try:
            _write_manifest_cas(
                filesystem,
                path,
                payload,
                expected_generation=generation,
            )
            return
        except Exception:
            continue

    raise RuntimeError(
        f"Failed to update partition manifest for {partition_path}"
    )

