import os
import sys
import tempfile
import json
import importlib.util

root = os.getcwd()
sys.path.insert(0, root)
sys.path.insert(0, os.path.join(root, 'data-engine'))

spec = importlib.util.spec_from_file_location('engine', os.path.join(root, 'data-engine', 'engine.py'))
engine = importlib.util.module_from_spec(spec)
spec.loader.exec_module(engine)

import pyarrow as pa

base = tempfile.mkdtemp(prefix='test_table_')
table_path = os.path.join(base, 'table')
os.makedirs(table_path, exist_ok=True)

schema = pa.schema([
    pa.field('a', pa.int64()),
    pa.field('b', pa.string()),
])

engine.create_table(table_path, schema)
engine.append(table_path, pa.table({'a':[1,2], 'b':['x','y']}))
engine.append(table_path, pa.table({'a':[3,4], 'b':['z','w']}))

with open(os.path.join(table_path, '_current_snapshot.json'), 'r') as f:
    ptr = json.load(f)
print('final pointer:', ptr)

with open(ptr['snapshot'], 'r') as f:
    snap = json.load(f)
print('final snapshot:', snap)

manifest_path = snap['data_manifests'][0]
with open(manifest_path, 'r') as f:
    manifest = json.load(f)
print('manifest files count:', len(manifest['files']))
print('manifest files:', manifest['files'])
