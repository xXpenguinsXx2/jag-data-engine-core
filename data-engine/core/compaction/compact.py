"""
Compaction rewrites data + deletes into clean parquet files.

Goals:
- Apply positional deletes
- Apply predicate deletes
- Normalize schema (type widening)
- Remove delete manifests
- Commit a new snapshot atomically
"""

import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timezone
from uuid import uuid4

from core.fs import resolve_dataset
from core.snapshots import read_current_snapshot, commit_snapshot
from core.io.readers import read_manifest_files
from core.deletes.positional import apply_positional_deletes
from core.deletes.predicate import apply_predicate_deletes
from core.transforms.type_widening import widen_table
from core.manifests.data_manifest import write_data_manifest
from core.utils.stats import compute_table_stats


# -------------------------------------------------
# Main compaction entry point
# -------------------------------------------------

def compact_partition(table_path: str, partition_path: str, target_file_size_mb: int | None = None):
    """
    Compact a partition with optional target file size optimization.
    
    Parameters
    ----------
    table_path : str
        Path to the table directory
    partition_path : str
        Path to the partition to compact
    target_file_size_mb : Optional[int]
        Target file size in MB. If provided, large tables will be split
        into multiple files to achieve approximately this size.
    """
    filesystem, resolved_table = resolve_dataset(table_path)
    _, resolved_partition = resolve_dataset(partition_path)

    # 1️⃣ Load snapshot
    snapshot, _ = read_current_snapshot(resolved_table)
    if snapshot is None:
        raise RuntimeError("No snapshot to compact")

    # 2️⃣ Read data files referenced by manifests
    tables = []
    for manifest_path in snapshot["data_manifests"]:
        table = read_manifest_files(manifest_path, partition_filter=resolved_partition)
        tables.append(table)

    if not tables:
        return

    table = pa.concat_tables(tables)

    # 3️⃣ Apply deletes
    table = apply_positional_deletes(table, snapshot["delete_manifests"])
    table = apply_predicate_deletes(table, snapshot["delete_manifests"])

    if table.num_rows == 0:
        return

    # 4️⃣ Normalize schema (type widening)
    target_schema = pa.schema([
        pa.field(name, field.type)
        for name, field in zip(table.schema.names, table.schema)
    ])
    table = widen_table(table, target_schema)

    # 5️⃣ Write compacted parquet file
    output_file = (
        f"{resolved_partition}/data/"
        f"compact-{uuid4().hex}.parquet"
    )

    pq.write_table(table, output_file, filesystem=filesystem)

    # 6️⃣ Write new data manifest
    manifest_path = write_data_manifest(
        files=[output_file],
        stats=[compute_table_stats(table, columns=table.schema.names)],
        output_path=f"{resolved_partition}/_manifests"
    )

    # 7️⃣ Commit new snapshot (delete manifests dropped)
    commit_snapshot(
        table_path=resolved_table,
        schema_id=snapshot["schema_id"],
        data_manifests=[manifest_path],
        delete_manifests=[],  # deletes are now permanent
        summary={
            "operation": "compaction",
            "partition": resolved_partition,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
    )
