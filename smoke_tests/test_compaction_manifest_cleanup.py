import json
import os
import shutil
import sys
import tempfile

import pyarrow as pa
from pyarrow import fs

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data-engine"))

from engine import create_table, append, compact
from core.fs import resolve_dataset


def _build_table(rows: int, partition_value: str, suffix: int = 0) -> pa.Table:
    return pa.table({
        "id": pa.array(list(range(rows)), type=pa.int64()),
        "event_date": pa.array([partition_value] * rows, type=pa.string()),
        "payload": pa.array([f"row-{partition_value}-{suffix}-{i}" for i in range(rows)], type=pa.string()),
    })


def main():
    tmpdir = tempfile.mkdtemp(prefix="compaction-test-", dir=".")
    try:
        table_path = os.path.join(tmpdir, "test_table")
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),
            pa.field("event_date", pa.string(), nullable=False),
            pa.field("payload", pa.string(), nullable=False),
        ])
        create_table(table_path=table_path, schema=schema, partition_cols=["event_date"])

        append(table_path, _build_table(3, "2026-07-01", suffix=1))
        append(table_path, _build_table(2, "2026-07-01", suffix=2))

        append(table_path, _build_table(2, "2026-07-02", suffix=2))
        compact(table_path=table_path, cleanup_old_files=False)
        append(table_path, _build_table(2, "2026-07-01", suffix=3))
        compact(table_path=table_path, cleanup_old_files=False)

        filesystem, resolved = resolve_dataset(table_path)
        partition_dir = f"{resolved}/data/event_date=2026-07-01"
        manifest_path = None
        for entry in filesystem.get_file_info(fs.FileSelector(partition_dir, recursive=False)):
            if entry.type == fs.FileType.File and entry.path.endswith('.json') and '_partition_manifest' in os.path.basename(entry.path):
                manifest_path = entry.path
                break
        assert manifest_path is not None, "expected a partition manifest"

        with filesystem.open_input_file(manifest_path) as f:
            manifest = json.loads(f.read().decode())

        files = manifest.get("files", [])
        assert files, "partition manifest has no files"
        assert all(not os.path.basename(path).startswith("_partition_manifest") for path in files), files
        assert any(path.endswith(".parquet") for path in files), files

        old_dir = f"{partition_dir}/_old"
        assert filesystem.get_file_info(old_dir).type != 0, "expected _old directory to be created"

        compacted_files = [path for path in files if path.endswith(".parquet")]
        assert len(compacted_files) == 1, compacted_files
        assert os.path.basename(compacted_files[0]).startswith("comp-"), compacted_files

        for partition_value in ["2026-07-01", "2026-07-02"]:
            partition_dir = f"{resolved}/data/event_date={partition_value}"
            partition_manifest_path = None
            for entry in filesystem.get_file_info(fs.FileSelector(partition_dir, recursive=False)):
                if entry.type == fs.FileType.File and entry.path.endswith(".json") and "_partition_manifest" in os.path.basename(entry.path):
                    partition_manifest_path = entry.path
                    break
            assert partition_manifest_path is not None, partition_value
            with filesystem.open_input_file(partition_manifest_path) as f:
                partition_manifest = json.loads(f.read().decode())
            partition_files = [path for path in partition_manifest.get("files", []) if path.endswith(".parquet")]
            assert partition_files, partition_value
            assert len(partition_files) == 1, partition_files
            assert os.path.basename(partition_files[0]).startswith("comp-"), partition_files
            assert os.path.basename(partition_manifest_path).startswith("_partition_manifest-"), partition_manifest_path

        with filesystem.open_input_file(manifest_path) as f:
            compacted_manifest = json.loads(f.read().decode())

        stats = compacted_manifest.get("stats", [])
        assert len(stats) == 1, stats
        compacted_hashes = stats[0].get("compacted_file_hashes", [])
        assert len(compacted_hashes) >= 3, compacted_hashes
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    main()
