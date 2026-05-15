from pyarrow import fs
paths = [r'C:\Users\jagir\AppData\Local\Temp\test_path', 'C:/Users/jagir/AppData/Local/Temp/test_path', '/tmp/test_path']
for p in paths:
    try:
        fsys, norm = fs.FileSystem.from_uri(p)
        print('path', p, '=>', type(fsys).__name__, norm)
    except Exception as e:
        print('path', p, 'EXC', e)
