# core/io/manifest.py

from core.fs import resolve_filesystem
from datetime import datetime, timezone
import json
import uuid
import hashlib
from typing import List, Tuple
from pyarrow import fs

MANIFEST_DIR = "_manifests"
POINTER_FILE = "_current_manifest"
MAX_RETRIES = 5
FILE_HASH_CHUNK_SIZE = 65536  # 64KB chunks for hashing large files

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

def compute_file_hash(filesystem: fs.FileSystem, file_path: str) -> str:
    """
    Compute SHA256 hash of a file for deduplication.
    Reads file in chunks to handle large files efficiently.
    """
    hasher = hashlib.sha256()
    try:
        with filesystem.open_input_file(file_path) as f:
            while True:
                chunk = f.read(FILE_HASH_CHUNK_SIZE)
                if not chunk:
                    break
                hasher.update(chunk)
        return hasher.hexdigest()
    except Exception as e:
        raise RuntimeError(f"Failed to compute hash for {file_path}: {e}")


"""
Tracks immutable data files and partition stats.
"""

def _stable_manifest_filename(prefix: str, payload: dict) -> str:
    content = {k: v for k, v in payload.items() if k != "created_at"}
    payload_bytes = json.dumps(content, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(payload_bytes).hexdigest()[:12]
    return f"{prefix}-{digest}.json"


def write_data_manifest(files, stats, output_path):
    """
    Write a data manifest for unpartitioned tables or entire table.
    Returns path to the manifest file.
    """
    filesystem, resolved = resolve_filesystem(output_path)
    filesystem.create_dir(resolved, recursive=True)

    # Compute hash for each file and preserve insertion order
    enriched_stats = []
    for file_path, stat in zip(files, stats):
        if isinstance(stat, dict) and "file_hash" in stat:
            file_hash = stat["file_hash"]
        else:
            file_hash = compute_file_hash(filesystem, file_path)

        # Add hash to stat entry
        enriched_stat = stat.copy() if isinstance(stat, dict) else {}
        enriched_stat["file_hash"] = file_hash
        enriched_stats.append(enriched_stat)
    
    payload = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "files": files,  # Preserve insertion order - do NOT sort
        "stats": enriched_stats,
    }

    manifest_path = f"{resolved.rstrip('/')}/{_stable_manifest_filename('data_manifest', payload)}"

    with filesystem.open_output_stream(manifest_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    return manifest_path


def write_partition_manifest(partition_dir, files, stats, manifest_name: str | None = None):
    """
    Write a manifest for a partition or table root.
    Stores files and stats specific to that partition or unpartitioned table.
    
    Parameters
    ----------
    partition_dir : str
        Path to the partition directory or table data root
    files : list[str]
        Parquet files in this partition or table
    stats : list[dict]
        Stats for each file
    manifest_name : str
        Manifest filename to use (default: _partition_manifest.json)
    
    Returns
    -------
    str
        Path to the manifest
    """
    filesystem, resolved = resolve_filesystem(partition_dir)
    filesystem.create_dir(resolved, recursive=True)

    data_files = [
        file_path for file_path in files
        if isinstance(file_path, str) and file_path.lower().endswith('.parquet')
    ]
    
    # Compute hash for each file
    enriched_stats = []
    for file_path, stat in zip(data_files, stats):
        if isinstance(stat, dict) and "file_hash" in stat:
            file_hash = stat["file_hash"]
        else:
            file_hash = compute_file_hash(filesystem, file_path)

        enriched_stat = stat.copy() if isinstance(stat, dict) else {}
        enriched_stat["file_hash"] = file_hash
        enriched_stats.append(enriched_stat)
    
    payload = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "files": data_files,
        "stats": enriched_stats,
    }

    manifest_filename = manifest_name
    if not manifest_filename:
        manifest_filename = _stable_manifest_filename('_partition_manifest', payload)
    if manifest_filename.endswith('.json'):
        manifest_path = f"{resolved.rstrip('/')}/{manifest_filename}"
    else:
        manifest_path = f"{resolved.rstrip('/')}/{manifest_filename}.json"

    with filesystem.open_output_stream(manifest_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    return manifest_path


def write_partition_index(data_root, partition_manifests):
    """
    Write an index of all partition manifests.
    
    Parameters
    ----------
    data_root : str
        Path to data/ directory
    partition_manifests : dict[str, str]
        Map of partition key (e.g., 'event_date=2025-03-14') to manifest path
    
    Returns
    -------
    str
        Path to the partition index
    """
    filesystem, resolved = resolve_filesystem(data_root)
    filesystem.create_dir(resolved, recursive=True)

    index_path = f"{resolved.rstrip('/')}/_partition_index.json"
    
    payload = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "partition_manifests": partition_manifests,
    }

    with filesystem.open_output_stream(index_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    return index_path


def write_manifest(base_path: str, files: List[str]) -> str:
    return write_data_manifest(files=files, stats={}, output_path=base_path)
