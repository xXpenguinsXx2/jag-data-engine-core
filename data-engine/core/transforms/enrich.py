import pyarrow as pa
import pyarrow.compute as pc
from datetime import datetime
from typing import Callable

def add_metadata(
    table: pa.Table,
    *,
    source: str,
) -> pa.Table:
    now = pa.scalar(datetime.utcnow(), type=pa.timestamp("us"))

    return table.append_column("processed_at", pc.repeat(now, len(table))) \
                .append_column("source", pc.repeat(source, len(table)))

def derive_columns(
    table: pa.Table,
    derivations: dict[str, Callable[[pa.Table], pa.Array]],
) -> pa.Table:
    for name, fn in derivations.items():
        arr = fn(table)
        table = table.append_column(name, arr)

    return table

def enrich(
    table: pa.Table,
    *,
    source: str,
    derivations: dict[str, Callable] | None = None,
) -> pa.Table:
    table = add_metadata(table, source=source)

    if derivations:
        table = derive_columns(table, derivations)

    return table

def add_ingestion_timestamp(table: pa.Table, column="ingested_at") -> pa.Table:
    ts = pa.scalar(pa.timestamp("us").from_pylist(
        [None] * table.num_rows
    ))
    return table.append_column(column, pc.now())