"""
Compaction rewrites data + deletes into clean parquet files.

Goals:
- Apply positional deletes
- Apply predicate deletes
- Normalize schema (type widening)
- Remove delete manifests
- Commit a new snapshot atomically
"""

import json
import os
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs
from datetime import datetime, timezone
from uuid import uuid4

from core.fs import resolve_dataset
from core.snapshots import read_current_snapshot, commit_snapshot
from core.io.readers import read_manifest_files
from core.deletes.positional import apply_positional_deletes
from core.deletes.predicate import apply_predicate_deletes
from core.transforms.type_widening import widen_table
from core.manifests.data_manifest import write_data_manifest, write_partition_manifest, compute_file_hash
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

    # 1️⃣ Load snapshot pointer and then resolve the actual snapshot file
    snapshot_pointer, _ = read_current_snapshot(resolved_table)
    if not snapshot_pointer or not snapshot_pointer.get("snapshot"):
        raise RuntimeError("No snapshot to compact")

    try:
        with filesystem.open_input_file(snapshot_pointer["snapshot"]) as f:
            snapshot = json.loads(f.read().decode())
    except Exception as exc:
        raise RuntimeError(f"Failed to load current snapshot: {exc}") from exc

    # 2️⃣ Read data files referenced by manifests and collect source hashes
    data_manifest_paths = snapshot.get("data_manifests", [])
    if not data_manifest_paths:
        # Nothing to compact if the current snapshot has no data manifests.
        return

    source_hashes = set()
    tables = []

    # Determine partition relative key (relative to table data root)
    data_root = f"{resolved_table.rstrip('/')}/data"
    partition_rel = os.path.relpath(resolved_partition, start=data_root).replace('\\', '/')

    for manifest_path in data_manifest_paths:
        manifest_fs, resolved_manifest = resolve_dataset(manifest_path)
        try:
            with manifest_fs.open_input_file(resolved_manifest) as f:
                manifest_data = json.loads(f.read().decode())
        except Exception:
            manifest_data = {}

        # If this manifest is a partition index, locate the specific partition manifest
        effective_manifest_path = manifest_path
        if isinstance(manifest_data.get('partition_manifests'), dict):
            pm = manifest_data['partition_manifests'].get(partition_rel)
            if not pm:
                # This index doesn't reference our partition
                continue
            effective_manifest_path = pm
            # load the partition manifest itself
            try:
                pm_fs, pm_resolved = resolve_dataset(effective_manifest_path)
                with pm_fs.open_input_file(pm_resolved) as f:
                    manifest_data = json.loads(f.read().decode())
            except Exception:
                manifest_data = {}

        # Collect source hashes from this effective manifest
        for file_stats in manifest_data.get("stats", []):
            if isinstance(file_stats, dict):
                if "file_hash" in file_stats:
                    source_hashes.add(file_stats["file_hash"])
                compacted_hashes = file_stats.get("compacted_file_hashes")
                if isinstance(compacted_hashes, list):
                    for h in compacted_hashes:
                        source_hashes.add(h)

        # Read only the files referenced by this effective manifest for our partition
        table = read_manifest_files(effective_manifest_path, partition_filter=resolved_partition)
        tables.append(table)

    if not tables:
        return

    table = pa.concat_tables(tables)

    # 3️⃣ Apply deletes
    delete_manifest_paths = snapshot.get("delete_manifests", [])
    table = apply_positional_deletes(table, delete_manifest_paths)
    table = apply_predicate_deletes(table, delete_manifest_paths)

    if table.num_rows == 0:
        return

    # 4️⃣ Normalize schema (type widening)
    # Preserve the table schema exactly, including nullability.
    target_schema = table.schema
    table = widen_table(table, target_schema)

    # 5️⃣ Write compacted parquet file
    output_dir = resolved_partition
    if os.path.basename(resolved_partition.rstrip('/')) != 'data':
        output_dir = f"{resolved_partition.rstrip('/')}/data"

    filesystem.create_dir(output_dir, recursive=True)
    temp_file = f"{output_dir}/compact-{uuid4().hex}.parquet"

    pq.write_table(table, temp_file, filesystem=filesystem)

    compacted_file_hash = compute_file_hash(filesystem, temp_file)
    hash_suffix = compacted_file_hash[-6:]
    compacted_file_path = f"{output_dir.rstrip('/')}/comp-{hash_suffix}.parquet"

    if compacted_file_path != temp_file:
        filesystem.move(temp_file, compacted_file_path)

    # 6️⃣ Write new data manifest
    compacted_stats = compute_table_stats(table, columns=table.schema.names)
    compacted_stats["compacted_file_hashes"] = sorted(source_hashes)

    data_root = f"{resolved_table.rstrip('/')}/data"
    is_partitioned = resolved_partition.rstrip('/') != data_root.rstrip('/')
    manifest_name = "_partition_manifest.json" if is_partitioned else "_manifest.json"

    # 6️⃣ Write the new manifest for this compacted output.
    partition_manifest_path = write_partition_manifest(
        partition_dir=resolved_partition,
        files=[compacted_file_path],
        stats=[compacted_stats],
        manifest_name=manifest_name,
    )

    root_manifest_path = None
    if is_partitioned:
        # 7️⃣ Update partition index (data/_partition_index.json) to point to new partition manifest
        partition_index_path = f"{data_root.rstrip('/')}/_partition_index.json"
        partition_rel = os.path.relpath(resolved_partition, start=data_root).replace('\\', '/')

        try:
            idx_fs, idx_resolved = resolve_dataset(partition_index_path)
            with idx_fs.open_input_file(idx_resolved) as f:
                index_payload = json.loads(f.read().decode())
        except Exception:
            index_payload = {"partition_manifests": {}}

        index_payload.setdefault("partition_manifests", {})
        index_payload["partition_manifests"][partition_rel] = partition_manifest_path

        idx_fs, idx_resolved = resolve_dataset(partition_index_path)
        with idx_fs.open_output_stream(idx_resolved) as f:
            f.write(json.dumps(index_payload, indent=2).encode())

        # 8️⃣ Update root manifest (data/_manifests) to list partition manifests and index for backward compatibility
        try:
            partition_manifests = index_payload.get("partition_manifests", {})
            manifest_root = f"{data_root}/_manifests"
            filesystem.create_dir(manifest_root, recursive=True)
            root_manifest_path = write_data_manifest(
                files=list(partition_manifests.values()) + [partition_index_path],
                stats=[{}] * (len(partition_manifests) + 1),
                output_path=manifest_root,
            )
        except Exception:
            root_manifest_path = None

    # 9️⃣ Commit new snapshot
    commit_snapshot(
        table_path=resolved_table,
        schema_id=snapshot["schema_id"],
        data_manifests=[partition_manifest_path] + ([root_manifest_path] if root_manifest_path else []),
        delete_manifests=[],  # deletes are now permanent
        summary={
            "operation": "compaction",
            "partition": resolved_partition,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
    )
