import pyarrow as pa
import pyarrow.compute as pc
from typing import Dict, Iterable


def normalize_columns(table: pa.Table) -> pa.Table:
    names = [
        name.strip()
            .lower()
            .replace(" ", "_")
        for name in table.schema.names
    ]
    return table.rename_columns(names)


def enforce_schema(
    table: pa.Table,
    schema: Dict[str, pa.DataType],
) -> pa.Table:
    """
    Cast columns to target Arrow types.
    """
    cols = []

    for name in table.schema.names:
        col = table[name]

        if name in schema:
            col = pc.cast(col, schema[name], safe=False)

        cols.append(col)

    return pa.table(cols, names=table.schema.names)


def drop_nulls(
    table: pa.Table,
    columns: Iterable[str],
) -> pa.Table:
    mask = None

    for col in columns:
        non_null = pc.is_valid(table[col])
        mask = non_null if mask is None else pc.and_(mask, non_null)

    return table.filter(mask)

def trim_strings(table: pa.Table, columns: list[str]) -> pa.Table:
    arrays = []
    for field in table.schema:
        if field.name in columns and pa.types.is_string(field.type):
            arrays.append(pc.utf8_trim(table[field.name]))
        else:
            arrays.append(table[field.name])
    return pa.Table.from_arrays(arrays, schema=table.schema)

def dedupe(
    table: pa.Table,
    keys: Iterable[str],
) -> pa.Table:
    """
    Drop duplicate rows using key columns.
    """
    key_arrays = [table[k] for k in keys]
    _, unique_indices = pc.unique(
        pa.StructArray.from_arrays(key_arrays, list(keys)),
        return_inverse=False,
        return_counts=False,
        return_indices=True,
    )

    return table.take(unique_indices)


def clean(
    table: pa.Table,
    *,
    schema: Dict[str, pa.DataType] | None = None,
    required: Iterable[str] | None = None,
    dedupe_keys: Iterable[str] | None = None,
) -> pa.Table:
    table = normalize_columns(table)

    if schema:
        table = enforce_schema(table, schema)

    if required:
        table = drop_nulls(table, required)

    if dedupe_keys:
        table = dedupe(table, dedupe_keys)

    return table
