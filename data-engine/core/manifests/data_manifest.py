# core/io/manifest.py

from core.fs import resolve_filesystem
from datetime import datetime, timezone
import json
import uuid
from typing import List, Tuple
from pyarrow import fs

MANIFEST_DIR = "_manifests"
POINTER_FILE = "_current_manifest"
MAX_RETRIES = 5

def _manifest_path(base: str, version: int) -> str:
    return f"{base.rstrip('/')}/{MANIFEST_DIR}/manifest-{version:06d}.json"


def _pointer_path(base: str) -> str:
    return f"{base.rstrip('/')}/{POINTER_FILE}"


def read_pointer(
    base_path: str,
) -> Tuple[dict | None, int | None]:
    """
    Returns (pointer_payload, generation_id)
    """
    filesystem, resolved = resolve_filesystem(base_path)

    try:
        info = filesystem.get_file_info(_pointer_path(resolved))
        with filesystem.open_input_file(_pointer_path(resolved)) as f:
            payload = json.loads(f.read().decode())
        generation = getattr(info, 'generation', None)
        return payload, generation
    except Exception:
        return None, None


def read_manifest(base_path: str) -> dict | None:
    pointer, _ = read_pointer(base_path)
    if not pointer:
        return None

    filesystem, _ = resolve_filesystem(base_path)
    with filesystem.open_input_file(pointer["manifest"]) as f:
        return json.loads(f.read().decode())


def _write_pointer_atomic(
    filesystem: fs.FileSystem,
    pointer_path: str,
    payload: dict,
    expected_generation: int | None,
) -> None:
    """
    Attempt CAS write on pointer.
    """
    opts = None

    # GCS supports generation conditions
    if isinstance(filesystem, fs.GcsFileSystem) and expected_generation is not None:
        opts = fs.FileSystemWriteOptions(
            if_generation_match=expected_generation
        )

    with filesystem.open_output_stream(
        pointer_path,
        options=opts,
    ) as f:
        f.write(json.dumps(payload, indent=2).encode())


def write_new_manifest(
    base_path: str,
    files: List[str],
) -> None:
    filesystem, resolved = resolve_filesystem(base_path)

    for attempt in range(MAX_RETRIES):
        pointer, generation = read_pointer(resolved)
        next_version = (pointer["version"] + 1) if pointer else 1

        manifest_path = _manifest_path(resolved, next_version)

        # 1️⃣ write immutable manifest
        manifest_payload = {
            "version": next_version,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "files": sorted(files),
        }

        with filesystem.open_output_stream(manifest_path) as f:
            f.write(json.dumps(manifest_payload, indent=2).encode())

        # 2️⃣ attempt atomic pointer swap
        pointer_payload = {
            "version": next_version,
            "manifest": manifest_path,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }

        try:
            _write_pointer_atomic(
                filesystem,
                _pointer_path(resolved),
                pointer_payload,
                expected_generation=generation,
            )
            return  # success
        except Exception:
            # CAS failed → retry
            continue

    raise RuntimeError("Failed to commit manifest after retries")

# def write_new_table_manifest(
#     base_path: str,
#     partitions: dict[str, str],
# ) -> None:
#     filesystem, resolved = resolve_filesystem(base_path)

#     pointer, generation = read_pointer(resolved)
#     next_version = (pointer["version"] + 1) if pointer else 1

#     manifest_path = _manifest_path(resolved, next_version)

#     payload = {
#         "version": next_version,
#         "created_at": datetime.now(timezone.utc).isoformat(),
#         "partitions": partitions,
#     }

#     with filesystem.open_output_stream(manifest_path) as f:
#         f.write(json.dumps(payload, indent=2).encode())

#     # CAS pointer swap (as implemented earlier)

"""
Tracks immutable data files and partition stats.
"""

def write_data_manifest(files, stats, output_path):
    filesystem, resolved = resolve_filesystem(output_path)
    filesystem.create_dir(resolved, recursive=True)

    manifest_path = f"{resolved.rstrip('/')}/data_manifest-{uuid.uuid4().hex}.json"
    payload = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "files": files,
        "stats": stats,
    }

    with filesystem.open_output_stream(manifest_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    return manifest_path


def write_manifest(base_path: str, files: List[str]) -> str:
    return write_data_manifest(files=files, stats={}, output_path=base_path)
