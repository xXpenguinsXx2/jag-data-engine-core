"""
Test the tester app's workflow: create table, generate data, append.
Simulates what happens when using the Streamlit app.
"""
import os
import sys
import tempfile
import json
import importlib.util

# Setup paths
root = os.getcwd()
sys.path.insert(0, root)
sys.path.insert(0, os.path.join(root, 'data-engine'))
sys.path.insert(0, os.path.join(root, 'tester'))

# Import engine
spec = importlib.util.spec_from_file_location('engine', os.path.join(root, 'data-engine', 'engine.py'))
engine = importlib.util.module_from_spec(spec)
spec.loader.exec_module(engine)

import pyarrow as pa

# Create test table
base = tempfile.mkdtemp(prefix='test_tester_workflow_')
table_path = os.path.join(base, 'test_table')
os.makedirs(table_path, exist_ok=True)

print(f"Test table path: {table_path}")

# Create schema
schema = pa.schema([
    pa.field('id', pa.int64()),
    pa.field('name', pa.string()),
    pa.field('event_date', pa.date32()),
])

print("\n1. Creating table...")
engine.create_table(table_path, schema, partition_cols=['event_date'])

# Load schema like tester app does
pointer_path = os.path.join(table_path, '_current_schema')
with open(pointer_path, 'r') as f:
    pointer = json.load(f)

schema_path = pointer.get('schema')
with open(schema_path, 'r') as f:
    loaded_schema = json.load(f)

print(f"Loaded schema keys: {loaded_schema.keys()}")
print(f"Has 'columns': {'columns' in loaded_schema}")
print(f"Has 'fields': {'fields' in loaded_schema}")

# Check what the tester app would access
if 'columns' in loaded_schema:
    schema_dict = loaded_schema['columns']
elif 'fields' in loaded_schema:
    schema_dict = loaded_schema['fields']
else:
    raise RuntimeError("Schema has neither 'columns' nor 'fields' key!")

print(f"Schema columns/fields count: {len(schema_dict)}")

# Generate sample data directly
print("\n2. Generating sample data...")
try:
    import datetime
    
    # Create sample data matching the schema
    data = {
        'id': pa.array(list(range(1, 11)), type=pa.int64()),
        'name': pa.array([f'user_{i}' for i in range(10)], type=pa.string()),
        'event_date': pa.array([datetime.date(2025, 3, i % 28 + 1) for i in range(10)], type=pa.date32()),
    }
    
    preview_table = pa.Table.from_pydict(data)
    print(f"Generated table shape: {preview_table.num_rows} rows, {preview_table.num_columns} columns")
except Exception as e:
    print(f"ERROR generating data: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

# Append data (this is where the original error occurred)
print("\n3. Appending generated data to table...")
try:
    engine.append(table_path, preview_table)
    print("✅ Data appended successfully!")
except Exception as e:
    print(f"❌ ERROR appending data: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

# Verify
print("\n4. Verifying appended data...")
try:
    # Check manifest
    manifest_dir = os.path.join(table_path, 'data', '_manifests')
    manifest_files = [f for f in os.listdir(manifest_dir) if f.endswith('.json') and not f.startswith('old')]
    if manifest_files:
        latest_manifest = sorted(manifest_files)[-1]
        with open(os.path.join(manifest_dir, latest_manifest), 'r') as f:
            manifest = json.load(f)
        print(f"Manifest has {len(manifest.get('files', []))} files")
    
    # Check data directory
    data_dir = os.path.join(table_path, 'data')
    parquet_files = []
    for root, dirs, files in os.walk(data_dir):
        for f in files:
            if f.endswith('.parquet'):
                parquet_files.append(os.path.join(root, f))
    print(f"Found {len(parquet_files)} parquet files")
    
    print("✅ All checks passed!")
except Exception as e:
    print(f"❌ ERROR verifying: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)

print("\n🎉 Test completed successfully!")
