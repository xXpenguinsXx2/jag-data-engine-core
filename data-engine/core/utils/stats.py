# core/transforms/stats.py
import pyarrow as pa
from typing import Dict, Any

def compute_table_stats(
    table: pa.Table,
    columns: list[str],
) -> Dict[str, dict]:
    """
    Compute min/max stats for selected columns.
    """
    stats = {}

    for col in columns:
        array = table[col].combine_chunks()

        if pa.types.is_null(array.type):
            continue

        min_val = pa.compute.min(array).as_py()
        max_val = pa.compute.max(array).as_py()

        if min_val is None or max_val is None:
            continue

        stats[col] = {
            "min": _normalize(min_val),
            "max": _normalize(max_val),
        }

    return stats


def merge_stats(
    existing: Dict[str, dict] | None,
    incoming: Dict[str, dict],
) -> Dict[str, dict]:
    """
    Merge min/max stats.
    """
    if not existing:
        return incoming

    merged = dict(existing)

    for col, vals in incoming.items():
        if col not in merged:
            merged[col] = vals
        else:
            current = merged[col]
            merged[col] = {
                "min": min(current["min"], vals["min"]),
                "max": max(current["max"], vals["max"]),
            }

    return merged


def _normalize(value: Any) -> Any:
    """
    Normalize Arrow scalars to JSON-friendly types.
    """
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value
