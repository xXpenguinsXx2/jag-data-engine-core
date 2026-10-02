import os
import sys
import threading
import time
from pathlib import Path

import pyarrow as pa

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "data-engine"))

import engine  # noqa: E402


def test_append_creates_and_clears_operation_lock(tmp_path):
    table_path = str(tmp_path / "lock_table")
    schema = pa.schema([
        pa.field("id", pa.int64()),
        pa.field("value", pa.string()),
    ])

    engine.create_table(table_path, schema)
    table = pa.table({"id": [1, 2], "value": ["a", "b"]})

    lock_path = os.path.join(table_path, "_operation.lock.json")
    assert not os.path.exists(lock_path)

    done = {}

    def run_append():
        engine.append(table_path, table)
        done["finished"] = True

    thread = threading.Thread(target=run_append, daemon=True)
    thread.start()

    for _ in range(100):
        if os.path.exists(lock_path):
            break
        time.sleep(0.01)

    assert os.path.exists(lock_path), "append did not create the operation lock file"

    thread.join(timeout=5)
    assert done.get("finished") is True
    assert not os.path.exists(lock_path), "append did not clear the operation lock file"
