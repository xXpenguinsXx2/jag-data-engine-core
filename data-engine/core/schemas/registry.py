# core/schemas/registry.py

import json
import uuid
from datetime import datetime, timezone
import pyarrow as pa

from core.fs import resolve_dataset

def register_schema(
    table_path: str,
    schema_definition: dict | pa.Schema,
) -> str:
    """
    Persist a schema definition and return a schema_id.
    """

    filesystem, resolved = resolve_dataset(table_path)

    schemas_dir = f"{resolved}/_schemas"
    filesystem.create_dir(schemas_dir, recursive=True)

    schema_id = uuid.uuid4().hex
    schema_path = f"{resolved}/_schemas/schema-{schema_id}.json"

    if isinstance(schema_definition, pa.Schema):
        columns = [
            {
                "id": idx + 1,
                "name": field.name,
                "type": str(field.type),
                "nullable": field.nullable,
            }
            for idx, field in enumerate(schema_definition)
        ]
        payload = {
            "schema_id": schema_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "columns": columns,
            "partition_cols": [],
            "partitions": [],
            "clustering": [],
            "ttl": {"enabled": False},
            "indexes": [],
            "cloud_overrides": {},
            "metadata": {},
        }
    else:
        normalized_columns = []
        for idx, col in enumerate(schema_definition.get("columns", [])):
            normalized_columns.append({
                "id": col.get("id", idx + 1),
                "name": col.get("name") or col.get("column_name") or col.get("columnName"),
                "type": col.get("type"),
                "nullable": col.get("nullable", True),
                **{k: v for k, v in col.items() if k not in {"id", "name", "column_name", "columnName", "type", "nullable"}},
            })

        payload = {
            "schema_id": schema_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "table_name": schema_definition.get("table_name"),
            "description": schema_definition.get("description"),
            "columns": normalized_columns,
            "partition_cols": schema_definition.get("partition_cols", schema_definition.get("partitions", [])),
            "partition_flavor": schema_definition.get("partition_flavor", "hive"),
            "clustering": schema_definition.get("clustering", []),
            "ttl": schema_definition.get("ttl", {"enabled": False}),
            "indexes": schema_definition.get("indexes", []),
            "cloud_overrides": schema_definition.get("cloud_overrides", {}),
            "metadata": schema_definition.get("metadata", {}),
        }

    with filesystem.open_output_stream(schema_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    pointer_path = f"{resolved}/_current_schema"
    pointer_payload = {
        "schema_id": schema_id,
        "schema": schema_path,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

    with filesystem.open_output_stream(pointer_path) as f:
        f.write(json.dumps(pointer_payload, indent=2).encode())

    return schema_id

