import os
import tempfile
import json
import sys
import importlib.util

root = os.getcwd()
sys.path.insert(0, root)
sys.path.insert(0, os.path.join(root, 'data-engine'))

spec = importlib.util.spec_from_file_location('engine', os.path.join(root, 'data-engine', 'engine.py'))
engine = importlib.util.module_from_spec(spec)
spec.loader.exec_module(engine)

import pyarrow as pa
base = tempfile.mkdtemp(prefix='test_table_')
print('base', base)
table_path = os.path.join(base, 'table')
os.makedirs(table_path, exist_ok=True)

schema = pa.schema([
    pa.field('a', pa.int64()),
    pa.field('b', pa.string()),
])

engine.create_table(table_path, schema)
try:
    cur, gen = engine.read_current_snapshot(table_path)
    print('read_current_snapshot before append:', cur, gen)
except Exception as e:
    import traceback
    traceback.print_exc()

engine.append(table_path, pa.table({'a':[1,2], 'b':['x','y']}))
try:
    cur, gen = engine.read_current_snapshot(table_path)
    print('read_current_snapshot after first append:', cur, gen)
except Exception as e:
    import traceback
    traceback.print_exc()

engine.append(table_path, pa.table({'a':[3,4], 'b':['z','w']}))
try:
    cur, gen = engine.read_current_snapshot(table_path)
    print('read_current_snapshot after second append:', cur, gen)
except Exception as e:
    import traceback
    traceback.print_exc()
