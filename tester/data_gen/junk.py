import pyarrow as pa
import numpy as np
import pandas as pd
from faker import Faker
from datetime import datetime, timedelta
import uuid
import json
import os

fake = Faker()

# Type mapping from string to PyArrow types
TYPE_MAP = {
    "STRING": pa.string(),
    "INT": pa.int64(),
    "FLOAT": pa.float64(),
    "BOOLEAN": pa.bool_(),
    "TIMESTAMP": pa.timestamp("us"),
    "DATE": pa.date32(),
    "BYTES": pa.binary(),
    "DECIMAL": pa.decimal128(38, 2),
    "JSON": pa.string(),  # Store JSON as string
}

def _generate_value(column_type: str, nullable: bool = False, auto_generate: str = "NONE"):
    """Generate a single value matching the column type."""
    
    if auto_generate == "UUID":
        return str(uuid.uuid4())
    elif auto_generate == "SEQUENCE":
        return np.random.randint(1, 1000000)
    
    if nullable and np.random.random() < 0.1:  # 10% null rate
        return None
    
    if column_type == "STRING":
        return fake.word()
    elif column_type == "INT":
        return np.random.randint(-1000000, 1000000)
    elif column_type == "FLOAT":
        return np.random.randn()
    elif column_type == "BOOLEAN":
        return bool(np.random.choice([True, False]))
    elif column_type == "TIMESTAMP":
        return datetime.utcnow() - timedelta(days=np.random.randint(0, 365))
    elif column_type == "DATE":
        return (datetime.utcnow() - timedelta(days=np.random.randint(0, 365))).date()
    elif column_type == "BYTES":
        return fake.word().encode()
    elif column_type == "DECIMAL":
        return float(np.random.uniform(-999999.99, 999999.99))
    elif column_type == "JSON":
        return json.dumps({"key": fake.word(), "value": np.random.randint(0, 100)})
    elif column_type.startswith("ARRAY<"):
        inner_type = column_type.replace("ARRAY<", "").replace(">", "")
        return [_generate_value(inner_type, nullable=False) for _ in range(np.random.randint(1, 5))]
    else:
        return fake.word()

def generate_junk_table(n: int = 1000):
    """Generate legacy junk table (hardcoded schema)."""
    now = datetime.utcnow()

    return pa.table({
        "id": np.arange(n),
        "event_type": [fake.word() for _ in range(n)],
        "value": np.random.randn(n),
        "event_time": [
            now - timedelta(minutes=np.random.randint(0, 10000))
            for _ in range(n)
        ],
    })

def generate_data_from_schema(
    schema: list,
    num_records: int = 100,
    output_format: str = "parquet",
    output_path: str = None
):
    """
    Generate data matching a dynamic schema from the Streamlit app.
    
    Parameters
    ----------
    schema : list of dict
        Each dict contains: column_name, type, nullable, auto_generate, etc.
    num_records : int
        Number of records to generate (default 100)
    output_format : str
        Output format: "parquet", "csv", or "arrow" (returns pa.Table)
    output_path : str, optional
        Path to write output file (if format is parquet or csv)
    
    Returns
    -------
    pa.Table or None
        If output_format is "arrow", returns the PyArrow table.
        Otherwise, writes to file and returns the output path.
    """
    
    data = {}
    
    for col_def in schema:
        col_name = col_def.get("column_name") or col_def.get("name") or col_def.get("columnName")
        col_type = col_def.get("type", "STRING")
        nullable = col_def.get("nullable", True)
        auto_generate = col_def.get("auto_generate", "NONE")
        
        values = []
        for _ in range(num_records):
            value = _generate_value(col_type, nullable, auto_generate)
            values.append(value)
        
        # Convert to appropriate PyArrow type
        pa_type = TYPE_MAP.get(col_type, pa.string())
        
        try:
            data[col_name] = pa.array(values, type=pa_type)
        except Exception:
            # Fallback: store as string if type conversion fails
            data[col_name] = pa.array([str(v) if v is not None else None for v in values], type=pa.string())
    
    table = pa.table(data)
    
    if output_format == "arrow":
        return table
    elif output_format == "parquet":
        if output_path:
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            pa.parquet.write_table(table, output_path)
            return output_path
        else:
            raise ValueError("output_path required for parquet format")
    elif output_format == "csv":
        if output_path:
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            df = table.to_pandas()
            df.to_csv(output_path, index=False)
            return output_path
        else:
            raise ValueError("output_path required for csv format")
    else:
        raise ValueError(f"Unsupported output_format: {output_format}")

