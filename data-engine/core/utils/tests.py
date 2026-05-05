
import pyarrow as pa
import pandas as pd
import os 
import traceback
from engine import (
    create_table,
    append,
    delete_where,
    compact,
    vacuum,
)
from data_gen import generate_junk_table

def local_test():
    BASE_PATH = os.path.dirname(os.path.realpath(__file__))
    table_name = "events"
    table_path = f"{BASE_PATH}/{table_name}"
    print(table_path)
    schema = pa.schema([
        pa.field("id", pa.int64()),
        pa.field("event_type", pa.string()),
        pa.field("value", pa.float64()),
        pa.field("event_time", pa.timestamp("us")),
    ])

    try:
        create_table(table_path, schema)
    except Exception:
        traceback.print_exc()
        raise

    table = generate_junk_table(1000)

    try:
        append(table_path, table, partition_cols=["event_time"])
    except Exception:
        traceback.print_exc()
        raise
    """
        try:
        delete_where(
        table_path,
        column="value",
        op="<",
        value=0.2,
        )
    except Exception:
        traceback.print_exc()
        raise

    try:
        compact(table_path)
    except Exception:
        traceback.print_exc()
        raise
        
    try:
        vacuum(table_path)
    except Exception:
        traceback.print_exc()
        raise
    
    """
    #append(table_path, table, partition_cols=["event_time"])

random_data_df = local_test()
print(random_data_df)
