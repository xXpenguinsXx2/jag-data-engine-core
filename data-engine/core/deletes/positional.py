"""
Row-level deletes via (file, row_id).
Stored as parquet.
"""
import pyarrow as pa
import pyarrow.parquet as pq
import json
from datetime import datetime
from uuid import uuid4
from core.fs import resolve_filesystem
from core.manifests.delete_manifest import update_delete_manifest

def write_position_deletes(
    partition_path: str,
    deletes: list[tuple[str, int]],
) -> None:
    if not deletes:
        return

    filesystem, resolved = resolve_filesystem(partition_path)

    file_paths, positions = zip(*deletes)

    table = pa.Table.from_arrays(
        [
            pa.array(file_paths),
            pa.array(positions, type=pa.int64()),
        ],
        names=["file_path", "row_position"],
    )

    delete_file = (
        f"{resolved.rstrip('/')}/deletes/"
        f"delete-{uuid4().hex}.parquet"
    )

    pq.write_table(table, delete_file, filesystem=filesystem)

    update_delete_manifest(
        partition_path,
        [delete_file],
    )

def apply_positional_deletes(
    table: pa.Table,
    file_path: str,
    delete_tables: list[pa.Table],
) -> pa.Table:
    deleted = set()

    for dt in delete_tables:
        mask = dt["file_path"] == file_path
        positions = dt.filter(mask)["row_position"]
        deleted.update(positions.to_pylist())

    if not deleted:
        return table

    keep_indices = [
        i for i in range(table.num_rows)
        if i not in deleted
    ]

    return table.take(pa.array(keep_indices))
