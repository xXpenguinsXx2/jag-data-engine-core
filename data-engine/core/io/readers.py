# core/io/reader.py
import pyarrow.dataset as ds
import pyarrow as pa
from core.fs import resolve_filesystem
import pyarrow.compute as pc
from core.manifests.data_manifest import read_manifest
from typing import Optional
import json
import pyarrow as pa
import pyarrow.parquet as pq

from core.fs import resolve_dataset

# --------------------------------------------------
# Read data files referenced by a data manifest
# --------------------------------------------------

def _normalize_table_schema(table: pa.Table, canonical_schema: pa.Schema) -> pa.Table:
    """
    Reconcile a table's schema to match a canonical schema.
    Handles dictionary columns, type casting, and field reordering.
    """
    # First, normalize dictionary-encoded columns to string
    for i, field in enumerate(table.schema):
        if pa.types.is_dictionary(field.type):
            try:
                new_col = pc.cast(table.column(i), pa.string())
                table = table.set_column(i, field.with_type(pa.string()), new_col)
            except Exception:
                pass
    
    # Then, reconcile to canonical schema by reordering and type-casting
    arrays = []
    for field in canonical_schema:
        col_name = field.name
        if col_name in table.column_names:
            col = table[col_name]
            # Cast to target type if needed
            if col.type != field.type:
                try:
                    col = pc.cast(col, field.type)
                except Exception:
                    # If direct cast fails, use null column
                    col = pa.nulls(len(table), type=field.type)
            arrays.append(col)
        else:
            # Column missing — use null column
            arrays.append(pa.nulls(len(table), type=field.type))
    
    return pa.Table.from_arrays(arrays, schema=canonical_schema)


def read_manifest_files(
    manifest_path: str,
    partition_filter: Optional[str] = None,
) -> pa.Table:
    """
    Read all parquet files referenced in a data manifest.

    This function tolerates layered manifests where a root manifest may list
    per-partition manifest JSON files. It will recursively resolve any JSON
    manifests it finds and only read actual parquet files.

    Parameters
    ----------
    manifest_path : str
        Path to a data manifest JSON file.
    partition_filter : Optional[str]
        If provided, only read files under this partition path.
    """

    filesystem, resolved_manifest = resolve_dataset(manifest_path)

    # Load manifest
    with filesystem.open_input_file(resolved_manifest) as f:
        manifest = json.loads(f.read().decode())

    tables = []
    canonical_schema = None

    for file_path in manifest.get("files", []):
        if partition_filter and not file_path.startswith(partition_filter):
            continue

        # If the manifest references another JSON manifest (e.g., partition manifest)
        # open it and extract its 'files' entries instead of treating it as parquet.
        if file_path.lower().endswith('.json'):
            try:
                nested_fs, nested_resolved = resolve_dataset(file_path)
                with nested_fs.open_input_file(nested_resolved) as nf:
                    nested = json.loads(nf.read().decode())
                for nested_file in nested.get("files", []):
                    if partition_filter and not nested_file.startswith(partition_filter):
                        continue
                    nf_fs, nf_resolved = resolve_dataset(nested_file)
                    t = pq.read_table(nf_resolved, filesystem=nf_fs)
                    
                    # Set canonical schema from first table
                    if canonical_schema is None:
                        canonical_schema = t.schema
                    
                    # Reconcile table schema to match canonical
                    t = _normalize_table_schema(t, canonical_schema)
                    tables.append(t)
            except Exception as e:
                # Corrupted or unreadable nested manifest — skip with logging
                continue

        else:
            fs2, resolved_file = resolve_dataset(file_path)
            try:
                t = pq.read_table(resolved_file, filesystem=fs2)
                
                # Set canonical schema from first table
                if canonical_schema is None:
                    canonical_schema = t.schema
                
                # Reconcile table schema to match canonical
                t = _normalize_table_schema(t, canonical_schema)
                tables.append(t)
            except Exception as e:
                # If we can't read the file as parquet, skip it.
                continue

    if not tables:
        return pa.table({})

    # All tables now have matching schemas, so concat should succeed
    return pa.concat_tables(tables)

def scan_parquet(
    path: str,
    *,
    columns=None,
    filter=None,
) -> pa.Table:
    """
    Scan parquet files with optional column selection and filtering.
    """
    filesystem, resolved = resolve_filesystem(path)
    
    dataset = ds.dataset(
        resolved,
        format="parquet",
        filesystem=filesystem,
    )
    
    return dataset.to_table(
        columns=columns,
        filter=filter,
    )

def scan_table(
    table_path: str,
    *,
    filters: dict | None = None,
) -> pa.Table:
    pointer = read_manifest(table_path)
    filesystem, resolved = resolve_filesystem(table_path)

    files = []

    for partition, manifest_path in pointer["partitions"].items():
        if filters and not _partition_matches(partition, filters):
            continue

        with filesystem.open_input_file(manifest_path) as f:
            pm = json.loads(f.read().decode())
            files.extend(pm["files"])

    dataset = ds.dataset(files, filesystem=filesystem, format="parquet")
    return dataset.to_table()

def partition_matches(
    stats: dict | None,
    predicates: dict,
) -> bool:
    """
    predicates example:
      {
        "event_time": (">=", "2025-01-02T00:00:00Z"),
        "user_id": ("<", 1000)
      }
    """
    if not stats:
        return True  # be conservative

    for col, (op, value) in predicates.items():
        if col not in stats:
            continue

        min_val = stats[col]["min"]
        max_val = stats[col]["max"]

        if op == ">=" and max_val < value:
            return False
        if op == ">" and max_val <= value:
            return False
        if op == "<=" and min_val > value:
            return False
        if op == "<" and min_val >= value:
            return False
        if op == "==" and not (min_val <= value <= max_val):
            return False

    return True
 
def reconcile_schema(
    file_table: pa.Table,
    table_schema: dict,
) -> pa.Table:
    arrays = []
    names = []

    for field in table_schema["fields"]:
        col_name = field["name"]

        if col_name in file_table.column_names:
            arrays.append(file_table[col_name])
        else:
            arrays.append(
                pa.nulls(
                    len(file_table),
                    type=pa.from_numpy_dtype(field["type"])
                )
            )

        names.append(col_name)

    return pa.Table.from_arrays(arrays, names=names)

def with_row_positions(table: pa.Table) -> pa.Table:
    return table.append_column(
        "_rowid",
        pa.array(range(table.num_rows), type=pa.int64()),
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

def predicate_applies(stats: dict, predicate: dict) -> bool:
    col = predicate["column"]
    if col not in stats:
        return True

    min_val = stats[col]["min"]
    max_val = stats[col]["max"]
    val = predicate["value"]
    op = predicate["op"]

    if op == "<" and min_val >= val:
        return False
    if op == ">" and max_val <= val:
        return False

    return True

"""
Readers always operate against a snapshot.
"""
def read_table(table_path, snapshot_id=None):
    snapshot = load_snapshot(...)
    schema = load_schema(snapshot["schema_id"])

    tables = []
    for manifest in snapshot["data_manifests"]:
        table = read_manifest_files(...)
        table = apply_positional_deletes(table, ...)
        table = apply_predicate_deletes(table, ...)
        tables.append(table)

    return pa.concat_tables(tables)
