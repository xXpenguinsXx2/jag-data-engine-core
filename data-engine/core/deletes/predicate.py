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
    predicate_files: list[dict],
) -> pa.Table:
    mask = pa.array([True] * table.num_rows)

    for pd in predicate_files:
        col = pd["predicate"]["column"]
        op = pd["predicate"]["op"]
        val = pd["predicate"]["value"]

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
            raise ValueError(op)

        # delete rows where predicate is true
        mask = pc.and_(mask, pc.invert(cond))

    return table.filter(mask)