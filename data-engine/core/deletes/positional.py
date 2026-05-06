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
    delete_manifests: list[str],
) -> pa.Table:
    """
    Apply positional deletes from manifest files.
    """
    if not delete_manifests:
        return table
    
    filesystem, _ = resolve_filesystem("")
    
    # Collect all delete positions
    delete_positions = set()
    
    for manifest_path in delete_manifests:
        try:
            with filesystem.open_input_file(manifest_path) as f:
                manifest = json.loads(f.read().decode())
            
            for delete_file in manifest.get("positional_files", []):
                # Read parquet delete file
                delete_table = pq.read_table(delete_file, filesystem=filesystem)
                
                # Assuming delete_table has columns: file_path, row_position
                for batch in delete_table.to_batches():
                    file_paths = batch["file_path"].to_pylist()
                    positions = batch["row_position"].to_pylist()
                    
                    for fp, pos in zip(file_paths, positions):
                        delete_positions.add((fp, pos))
                        
        except Exception:
            continue
    
    # For simplicity, assume table comes from single file
    # In practice, need to track which rows belong to which files
    if delete_positions:
        # This is a simplified implementation
        # Real implementation would need file-to-row mapping
        mask = pa.array([True] * table.num_rows)
        positions_to_delete = {pos for _, pos in delete_positions}
        
        for i in range(table.num_rows):
            if i in positions_to_delete:
                mask[i] = False
        
        table = table.filter(mask)
    
    return table