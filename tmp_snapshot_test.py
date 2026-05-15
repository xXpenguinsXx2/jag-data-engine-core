import os
import tempfile
import sys
import importlib.util

root = os.getcwd()
sys.path.insert(0, root)
sys.path.insert(0, os.path.join(root, 'data-engine'))

spec = importlib.util.spec_from_file_location('core_snapshots', os.path.join(root, 'data-engine', 'core', 'snapshots.py'))
core_snapshots = importlib.util.module_from_spec(spec)
spec.loader.exec_module(core_snapshots)

base = tempfile.mkdtemp(prefix='test_table_')
print('base', base)

path = os.path.join(base, 'table')
os.makedirs(path, exist_ok=True)
with open(os.path.join(path, '_current_snapshot.json'), 'w') as f:
    f.write('{}')

try:
    cur, gen = core_snapshots.read_current_snapshot(path)
    print('result', cur, gen)
except Exception as e:
    import traceback
    traceback.print_exc()

print('file exists', os.path.exists(os.path.join(path, '_current_snapshot.json')))
print('file content', open(os.path.join(path, '_current_snapshot.json')).read())
