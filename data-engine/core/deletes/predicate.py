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

    delete_dir = f"{resolved.rstrip('/')}/deletes"
    filesystem.create_dir(delete_dir, recursive=True)

    delete_file = (
        f"{delete_dir}/pred-delete-{uuid4().hex}.json"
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

    mask = pa.array([True] * table.num_rows)
    
    for delete_file in delete_manifests:
        if not delete_file.endswith(".json"):
            continue

        filesystem, resolved = resolve_filesystem(delete_file)
        try:
            with filesystem.open_input_file(resolved) as f:
                delete_data = json.loads(f.read().decode())
        except Exception:
            continue

        if delete_data.get("type") != "predicate":
            continue

        col = delete_data["predicate"]["column"]
        op = delete_data["predicate"]["op"]
        val = delete_data["predicate"]["value"]

        if col not in table.column_names:
            continue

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

        mask = pc.and_(mask, pc.invert(cond))
    
    return table.filter(mask)