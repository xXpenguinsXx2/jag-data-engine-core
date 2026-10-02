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
from core.manifests.data_manifest import write_partition_manifest, compute_file_hash
from core.utils.stats import compute_table_stats


# -------------------------------------------------
# Main compaction entry point
# -------------------------------------------------

def _is_partition_manifest_path(path: str) -> bool:
    basename = os.path.basename(path)
    return basename.startswith('_partition_manifest') and basename.endswith('.json')


def compact_partition(
    table_path: str,
    partition_path: str,
    target_file_size_mb: int | None = None,
    snapshot: dict | None = None,
):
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

    if snapshot is None:
        snapshot_pointer, _ = read_current_snapshot(resolved_table)
        if not snapshot_pointer or not snapshot_pointer.get("snapshot"):
            raise RuntimeError("No snapshot to compact")

        try:
            with filesystem.open_input_file(snapshot_pointer["snapshot"]) as f:
                snapshot = json.loads(f.read().decode())
        except Exception as exc:
            raise RuntimeError(f"Failed to load current snapshot: {exc}") from exc

    # 2️⃣ Read data files referenced by manifests and collect source hashes.
    # We intentionally use the manifest set from the snapshot that was current when
    # this compaction started, rather than re-reading the pointer after each partition
    # compaction has already updated it.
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

        # If this manifest is a partition index, locate the specific partition manifest.
        # If it is a partition manifest already, use it directly.
        effective_manifest_path = manifest_path
        if isinstance(manifest_data.get('partition_manifests'), dict):
            pm = manifest_data['partition_manifests'].get(partition_rel)
            if not pm:
                # This index doesn't reference our partition.
                continue
            effective_manifest_path = pm
            try:
                pm_fs, pm_resolved = resolve_dataset(effective_manifest_path)
                with pm_fs.open_input_file(pm_resolved) as f:
                    manifest_data = json.loads(f.read().decode())
            except Exception:
                manifest_data = {}
        elif not manifest_path.lower().endswith('.json') or not _is_partition_manifest_path(manifest_path):
            # Keep iterating for non-partition manifests that may still reference manifests.
            pass

        # Collect source hashes from this effective manifest.
        # For a prior compacted output, preserve its historical compacted-source hashes
        # and avoid treating the compacted output file hash itself as a new source hash.
        files = manifest_data.get("files", [])
        stats = manifest_data.get("stats", [])
        for idx, file_path in enumerate(files):
            if not isinstance(file_path, str) or not file_path.lower().endswith('.parquet'):
                continue

            file_stats = stats[idx] if idx < len(stats) else {}
            if not isinstance(file_stats, dict):
                continue

            compacted_hashes = file_stats.get("compacted_file_hashes")
            if isinstance(compacted_hashes, list):
                for h in compacted_hashes:
                    source_hashes.add(h)
            elif "file_hash" in file_stats:
                source_hashes.add(file_stats["file_hash"])

        # Read only the files referenced by this effective manifest for our partition.
        # We use the resolved partition path rather than any partition-relative key here,
        # because the manifest entries are absolute parquet paths under the table data root.
        table = read_manifest_files(effective_manifest_path, partition_filter=resolved_partition)
        if table.num_rows:
            tables.append(table)

    if not tables:
        return

    # Ensure all tables have consistent schema before concatenation
    # Each manifest should already have normalized schemas from read_manifest_files(),
    # but ensure strict compatibility here
    if len(tables) > 1:
        canonical_schema = tables[0].schema
        normalized_tables = [tables[0]]
        
        for t in tables[1:]:
            if t.schema != canonical_schema:
                # Reorder and cast to match canonical schema
                arrays = []
                for field in canonical_schema:
                    col = t[field.name] if field.name in t.column_names else pa.nulls(len(t), type=field.type)
                    if col.type != field.type:
                        try:
                            col = pa.compute.cast(col, field.type)
                        except Exception:
                            col = pa.nulls(len(t), type=field.type)
                    arrays.append(col)
                t = pa.Table.from_arrays(arrays, schema=canonical_schema)
            normalized_tables.append(t)
        table = pa.concat_tables(normalized_tables)
    else:
        table = tables[0]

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

    # 5️⃣ Write compacted parquet file directly under the partition directory
    output_dir = resolved_partition.rstrip('/')
    filesystem.create_dir(output_dir, recursive=True)
    temp_file = f"{output_dir}/compact-{uuid4().hex}.parquet"

    pq.write_table(table, temp_file, filesystem=filesystem)

    compacted_file_hash = compute_file_hash(filesystem, temp_file)
    hash_suffix = compacted_file_hash[-6:]
    compacted_file_path = f"{output_dir}/comp-{hash_suffix}.parquet"

    if compacted_file_path != temp_file:
        filesystem.move(temp_file, compacted_file_path)

    data_root = f"{resolved_table.rstrip('/')}/data"

    # 6️⃣ Write new data manifest containing only the freshly compacted file
    compacted_stats = compute_table_stats(table, columns=table.schema.names)

    existing_compacted_hashes = []
    try:
        for entry in filesystem.get_file_info(fs.FileSelector(resolved_partition.rstrip('/'), recursive=False)):
            if entry.type != fs.FileType.File:
                continue
            basename = os.path.basename(entry.path)
            if not basename.startswith('_partition_manifest') or not basename.endswith('.json'):
                continue
            try:
                with filesystem.open_input_file(entry.path) as f:
                    existing_manifest = json.loads(f.read().decode())
            except Exception:
                continue
            for stat in existing_manifest.get("stats", []):
                if isinstance(stat, dict):
                    existing_hashes = stat.get("compacted_file_hashes")
                    if isinstance(existing_hashes, list):
                        existing_compacted_hashes.extend(existing_hashes)
    except Exception:
        existing_compacted_hashes = []

    merged_hashes = sorted(set(existing_compacted_hashes) | set(source_hashes))
    compacted_stats["compacted_file_hashes"] = merged_hashes

    # 6️⃣ Write the new manifest for this compacted output.
    partition_manifest_path = write_partition_manifest(
        partition_dir=resolved_partition,
        files=[compacted_file_path],
        stats=[compacted_stats],
    )

    return {
        "partition": resolved_partition,
        "partition_manifest_path": partition_manifest_path,
        "partition_rel": partition_rel,
        "compacted_file_path": compacted_file_path,
    }
