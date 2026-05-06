"""
Deferred delete intent.
Evaluated at read time.
"""
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
import json
from datetime import datetime, timezone
from uuid import uuid4
from core.fs import resolve_filesystem
from core.manifests.delete_manifest import update_delete_manifest

def write_predicate_delete(
    partition_path: str,
    column: str,
    op: str,
    value,
):
    filesystem, resolved = resolve_filesystem(partition_path)

    payload = {
        "type": "predicate",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "predicate": {
            "column": column,
            "op": op,
            "value": value,
        },
    }

    delete_file = (
        f"{resolved.rstrip('/')}/deletes/"
        f"pred-delete-{uuid4().hex}.json"
    )

    with filesystem.open_output_stream(delete_file) as f:
        f.write(json.dumps(payload, indent=2).encode())

    update_delete_manifest(
        partition_path,
        predicate_files=[delete_file],
    )

def apply_predicate_deletes(
    table: pa.Table,
    delete_manifests: list[str],  # List of manifest file paths
) -> pa.Table:
    """
    Apply predicate deletes from manifest files.
    """
    if not delete_manifests:
        return table
    
    filesystem, _ = resolve_filesystem("")  # Get filesystem from context
    
    mask = pa.array([True] * table.num_rows)
    
    for manifest_path in delete_manifests:
        try:
            with filesystem.open_input_file(manifest_path) as f:
                manifest = json.loads(f.read().decode())
            
            for delete_file in manifest.get("predicate_files", []):
                with filesystem.open_input_file(delete_file) as f:
                    delete_data = json.loads(f.read().decode())
                
                col = delete_data["predicate"]["column"]
                op = delete_data["predicate"]["op"]
                val = delete_data["predicate"]["value"]
                
                arr = table[col]
                
                if op == "<":
                    cond = pc.less(arr, val)
                elif op == "<=":
                    cond = pc.less_equal(arr, val)
                elif op == ">":
                    cond = pc.greater(arr, val)
                elif op == ">=":
                    cond = pc.greater_equal(arr, val)
                elif op == "==":
                    cond = pc.equal(arr, val)
                else:
                    raise ValueError(f"Unsupported operator: {op}")
                
                # Mark rows for deletion
                mask = pc.and_(mask, pc.invert(cond))
                
        except Exception:
            continue  # Skip malformed manifests
    
    return table.filter(mask)