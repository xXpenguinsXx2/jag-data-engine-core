# core/schemas/registry.py

import json
import uuid
from datetime import datetime, timezone
import pyarrow as pa

from core.fs import resolve_dataset

def register_schema(
    table_path: str,
    schema_definition: dict,   # <-- now accepts your full JSON schema
) -> str:
    """
    Persist a schema definition and return a schema_id.
    """

    filesystem, resolved = resolve_dataset(table_path)

    schemas_dir = f"{resolved}/_schemas"
    filesystem.create_dir(schemas_dir, recursive=True)

    schema_id = uuid.uuid4().hex
    schema_path = f"{resolved}/_schemas/schema-{schema_id}.json"

    # Build the payload exactly as you want it stored
    payload = {
        "schema_id": schema_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "table_name": schema_definition.get("table_name"),
        "description": schema_definition.get("description"),
        "columns": schema_definition.get("columns", []),
        "partitions": schema_definition.get("partitions", []),
        "clustering": schema_definition.get("clustering", []),
        "ttl": schema_definition.get("ttl", {"enabled": False}),
        "indexes": schema_definition.get("indexes", []),
        "cloud_overrides": schema_definition.get("cloud_overrides", {}),
        "metadata": schema_definition.get("metadata", {}),
    }

    with filesystem.open_output_stream(schema_path) as f:
        f.write(json.dumps(payload, indent=2).encode())

    return schema_id

