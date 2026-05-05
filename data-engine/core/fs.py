# core/fs.py
from pyarrow import fs
from typing import Tuple

def resolve_filesystem(path: str) -> Tuple[fs.FileSystem, str]:
    """
    Resolve filesystem + normalized path from a URI.

    Examples:
      - /tmp/data.parquet
      - file:///tmp/data.parquet
      - gs://my-bucket/data.parquet
    """
    filesystem, normalized_path = fs.FileSystem.from_uri(path)
    return filesystem, normalized_path

def resolve_dataset(path: str) -> Tuple[fs.FileSystem, str]:
    """
    Alias for dataset-oriented paths (tables, partitions).
    Kept explicit for semantic clarity.
    """
    return resolve_filesystem(path)

def ensure_dir(filesystem: fs.FileSystem, path: str):
    """
    Create a directory if it does not exist.
    Safe for concurrent calls.
    """
    info = filesystem.get_file_info(path)

    if info.type == fs.FileType.NotFound:
        filesystem.create_dir(path, recursive=True)