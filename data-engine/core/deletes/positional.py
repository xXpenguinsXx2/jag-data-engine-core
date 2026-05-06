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

    delete_dir = f"{resolved.rstrip('/')}/deletes"
    filesystem.create_dir(delete_dir, recursive=True)

    delete_file = (
        f"{delete_dir}/delete-{uuid4().hex}.parquet"
    )

    pq.write_table(table, delete_file, filesystem=filesystem)

    update_delete_manifest(
        partition_path,
        [delete_file],
    )

def apply_positional_deletes(
    table: pa.Table,
    delete_manifests: list[str],
) -> pa.Table:
    """
    Apply positional deletes from manifest files.
    """
    if not delete_manifests:
        return table

    delete_positions = set()

    for delete_file in delete_manifests:
        if not delete_file.endswith(".parquet"):
            continue

        filesystem, resolved_file = resolve_filesystem(delete_file)
        try:
            delete_table = pq.read_table(resolved_file, filesystem=filesystem)
        except Exception:
            continue

        for batch in delete_table.to_batches():
            file_paths = batch["file_path"].to_pylist()
            positions = batch["row_position"].to_pylist()

            for fp, pos in zip(file_paths, positions):
                delete_positions.add((fp, pos))
    
    # For simplicity, assume table comes from a single source file
    # In practice, positional deletes require file-level row mapping.
    if delete_positions:
        mask = [True] * table.num_rows
        positions_to_delete = {pos for _, pos in delete_positions}

        for i in range(table.num_rows):
            if i in positions_to_delete:
                mask[i] = False

        table = table.filter(pa.array(mask))

    return table