import os
import sys
import importlib.util

root = os.getcwd()
sys.path.insert(0, root)
sys.path.insert(0, os.path.join(root, 'data-engine'))

spec = importlib.util.spec_from_file_location('engine', os.path.join(root, 'data-engine', 'engine.py'))
engine = importlib.util.module_from_spec(spec)
spec.loader.exec_module(engine)

spec_fs = importlib.util.spec_from_file_location('core_fs', os.path.join(root, 'data-engine', 'core', 'fs.py'))
core_fs = importlib.util.module_from_spec(spec_fs)
spec_fs.loader.exec_module(core_fs)

print('resolve_dataset', core_fs.resolve_dataset)

p = r'C:\Users\jagir\AppData\Local\Temp\test_current_snapshot'
os.makedirs(p, exist_ok=True)
with open(os.path.join(p, '_current_snapshot.json'), 'w') as f:
    f.write('{}')

print('test path', p)
print('normalized', core_fs.resolve_dataset(p))

from pyarrow import fs
fsys, norm = fs.FileSystem.from_uri(p)
print('from_uri', fsys, norm)

try:
    fsys2, norm2 = core_fs.resolve_filesystem(p)
    print('resolve_filesystem:', fsys2, norm2)
    info = fsys2.get_file_info(os.path.join(norm2, '_current_snapshot.json'))
    print('info type', info.type, info.path)
    if info.type == fs.FileType.File:
        with fsys2.open_input_file(os.path.join(norm2, '_current_snapshot.json')) as f:
            print('read ok', f.read().decode())
except Exception as e:
    import traceback
    traceback.print_exc()
