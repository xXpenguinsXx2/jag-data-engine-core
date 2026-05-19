# core/io/schema.py
from core.fs import resolve_filesystem
from datetime import datetime, timezone
import json
from typing import List, Dict
import pyarrow as pa


SCHEMA_DIR = "_schemas"
POINTER_FILE = "_current_schema"

def _schema_path(base: str, schema_id: int) -> str:
    return f"{base.rstrip('/')}/{SCHEMA_DIR}/schema-{schema_id:04d}.json"

def _pointer_path(base: str) -> str:
    return f"{base.rstrip('/')}/{POINTER_FILE}"

def get_current_schema(table_path: str) -> dict | None:
    filesystem, resolved = resolve_filesystem(table_path)
    pointer_path = f"{resolved}/_current_schema"
    
    try:
        with filesystem.open_input_file(pointer_path) as f:
            pointer = json.loads(f.read().decode())
        
        schema_path = pointer["schema"]
        with filesystem.open_input_file(schema_path) as f:
            return json.loads(f.read().decode())
    except Exception:
        return None

def add_column(
    table_path: str,
    name: str,
    arrow_type: str,
    nullable: bool = True,
) -> None:
    filesystem, resolved = resolve_filesystem(table_path)

    current = get_current_schema(resolved)
    next_id = (current["schema_id"] + 1) if current else 1

    # Handle both "columns" and "fields" keys for backward compatibility
    fields = (current.get("columns") or current.get("fields", [])) if current else []

    next_field_id = max((f["id"] for f in fields), default=0) + 1

    fields.append({
        "id": next_field_id,
        "name": name,
        "type": arrow_type,
        "nullable": nullable,
    })

    schema_payload = {
        "schema_id": next_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "columns": fields,
    }

    schema_path = f"{resolved}/_schemas/schema-{next_id:04d}.json"

    with filesystem.open_output_stream(schema_path) as f:
        f.write(json.dumps(schema_payload, indent=2).encode())

    pointer_payload = {
        "schema_id": next_id,
        "schema": schema_path,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    
    with filesystem.open_output_stream(f"{resolved}/_current_schema") as f:
        f.write(json.dumps(pointer_payload, indent=2).encode())

def rename_column(
    table_path: str,
    old_name: str,
    new_name: str,
) -> None:
    filesystem, resolved = resolve_filesystem(table_path)

    current = get_current_schema(resolved)
    if not current:
        raise ValueError("No existing schema")

    # Handle both "columns" and "fields" keys for backward compatibility
    columns_list = current.get("columns") or current.get("fields", [])
    fields = []
    renamed = False

    for field in columns_list:
        if field["name"] == old_name:
            fields.append({
                **field,
                "name": new_name,
            })
            renamed = True
        else:
            fields.append(field)

    if not renamed:
        raise ValueError(f"Column not found: {old_name}")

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
def create_schema(columns: list[dict]) -> pa.Schema:
    """
    Create a pyarrow.Schema from a column specification.

    Parameters
    ----------
    columns : list of dict
        Each dict must contain:
          - name (str)
          - type (str)
          - nullable (bool)

    Returns
    -------
    pyarrow.Schema
    """

    fields = []

    for col in columns:
        name = col.get("name") or col.get("column_name") or col.get("columnName")
        if not name or "type" not in col:
            raise ValueError(f"Invalid column definition: {col}")

        pa_type = _parse_type(col["type"])
        nullable = col.get("nullable", True)

        fields.append(
            pa.field(name, pa_type, nullable=nullable)
        )

    return pa.schema(fields)

# --------------------------------------------------
# Internal helpers
# --------------------------------------------------

def _parse_type(type_str: str) -> pa.DataType:
    """
    Parse a string into a pyarrow.DataType.
    """
    if not isinstance(type_str, str):
        raise ValueError(f"Unsupported type: {type_str}")

    normalized = type_str.strip().lower()

    if normalized in {"string", "str", "utf8", "varchar", "text"}:
        return pa.string()
    if normalized in {"int", "integer", "int32", "i32"}:
        return pa.int32()
    if normalized in {"bigint", "int64", "i64"}:
        return pa.int64()
    if normalized in {"float", "float32", "real"}:
        return pa.float32()
    if normalized in {"double", "float64"}:
        return pa.float64()
    if normalized in {"bool", "boolean"}:
        return pa.bool_()
    if normalized == "date":
        return pa.date32()
    if normalized in {"timestamp", "timestamp[ms]", "timestamp(ms)", "timestamp_ms"}:
        return pa.timestamp("ms")
    if normalized in {"timestamp[us]", "timestamp(us)", "timestamp_us"}:
        return pa.timestamp("us")
    if normalized in {"bytes", "binary"}:
        return pa.binary()
    if normalized == "json":
        return pa.string()
    if normalized.startswith("array<") and normalized.endswith(">"):
        inner = normalized[len("array<"):-1].strip()
        return pa.list_(_parse_type(inner))
    if normalized.startswith("decimal"):
        if ":" in normalized:
            _, spec = normalized.split(":", 1)
            precision, scale = spec.split(",")
            return pa.decimal128(int(precision), int(scale))
        return pa.decimal128(38, 0)

    try:
        return pa.type_for_alias(normalized)
    except Exception as exc:
        raise ValueError(f"Unsupported type: {type_str}") from exc