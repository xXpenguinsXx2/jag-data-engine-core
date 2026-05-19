"""
Type widening logic.
Used during schema evolution and compaction.
"""
# core/transforms/type_widening.py
import pyarrow as pa
import json
from core.fs import resolve_filesystem
from core.schemas.schema import get_current_schema
from core.schemas import schema
from datetime import datetime, timezone

WIDENING_RULES = {
    pa.int8(): [pa.int16(), pa.int32(), pa.int64()],
    pa.int16(): [pa.int32(), pa.int64()],
    pa.int32(): [pa.int64()],
    pa.float32(): [pa.float64()],
    pa.string(): [pa.large_string()],
    pa.date32(): [pa.timestamp("us")],
}


def is_widening_allowed(old: pa.DataType, new: pa.DataType) -> bool:
    if old == new:
        return True
    return new in WIDENING_RULES.get(old, [])

def widen_array(array: pa.Array, target_type: pa.DataType) -> pa.Array:
    if array.type == target_type:
        return array
    return array.cast(target_type)

def widen_table(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    arrays = []
    for field in target_schema:
        col = table[field.name]
        if col.type != field.type:
            col = widen_array(col, field.type)
        arrays.append(col)
    return pa.Table.from_arrays(arrays, schema=target_schema)

def widen_column(
    table_path: str,
    column: str,
    new_arrow_type: str,
) -> None:
    filesystem, resolved = resolve_filesystem(table_path)
    current = get_current_schema(resolved)

    if not current:
        raise ValueError("No schema exists")

    new_type = pa.type_for_alias(new_arrow_type)

    # Handle both "columns" and "fields" keys for backward compatibility
    columns_list = current.get("columns") or current.get("fields", [])
    fields = []
    widened = False

    for field in columns_list:
        if field["name"] == column:
            old_type = pa.type_for_alias(field["type"])
            if not is_widening_allowed(old_type, new_type):
                raise ValueError(f"Cannot widen {old_type} to {new_type}")
            fields.append({
                **field,
                "type": new_arrow_type,
            })
            widened = True
        else:
            fields.append(field)

    if not widened:
        raise ValueError(f"Column not found: {column}")

    # Create new schema version
    next_id = current["schema_id"] + 1
    payload = {
        "schema_id": next_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "columns": fields,
    }

    schema_path = f"{resolved}/_schemas/schema-{next_id:04d}.json"
    with filesystem.open_output_stream(schema_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    pointer_payload = {
        "schema_id": next_id,
        "schema": schema_path,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    
    with filesystem.open_output_stream(f"{resolved}/_current_schema") as f:
        f.write(json.dumps(pointer_payload, indent=2).encode())

def enforce_schema(
    table: pa.Table,
    schema: dict,
) -> pa.Table:
    arrays = []
    names = []

    for field in schema["fields"]:
        name = field["name"]
        dtype = pa.type_for_alias(field["type"])

        if name in table.column_names:
            col = table[name]
            if col.type != dtype:
                col = col.cast(dtype)
            arrays.append(col)
        else:
            arrays.append(pa.nulls(len(table), dtype))

        names.append(name)

    return pa.Table.from_arrays(arrays, names=names)
