import json
import os
import shutil
import sys
import tempfile

import pyarrow as pa
from pyarrow import fs

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data-engine"))

from engine import create_table, append
from core.fs import resolve_dataset


def _build_table(rows: int, partition_value: str, suffix: int) -> pa.Table:
    return pa.table({
        "id": pa.array(list(range(rows)), type=pa.int64()),
        "event_date": pa.array([partition_value] * rows, type=pa.string()),
        "payload": pa.array([f"row-{suffix}-{i}" for i in range(rows)], type=pa.string()),
    })


def main():
    tmpdir = tempfile.mkdtemp(prefix="append-test-", dir=".")
    try:
        table_path = os.path.join(tmpdir, "test_table")
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),
            pa.field("event_date", pa.string(), nullable=False),
            pa.field("payload", pa.string(), nullable=False),
        ])
        create_table(table_path=table_path, schema=schema, partition_cols=["event_date"])

        append(table_path, _build_table(2, "2026-07-01", suffix=1))
        append(table_path, _build_table(3, "2026-07-01", suffix=2))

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
        assert len(files) == 2, files
        assert all(path.endswith(".parquet") for path in files), files
        assert all("part-" in os.path.basename(path) for path in files), files
        assert all(not os.path.basename(path).startswith("part-0") for path in files), files
        assert os.path.basename(manifest_path).startswith("_partition_manifest-"), manifest_path
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    main()
