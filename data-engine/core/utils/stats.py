# core/transforms/stats.py
import pyarrow as pa
from typing import Dict, Any

def compute_table_stats(
    table: pa.Table,
    columns: list[str],
) -> Dict[str, dict]:
    """
    Compute min/max/record_count stats for selected columns.
    """
    stats = {
        "record_count": table.num_rows,
        "fields": {}
    }

    for col in columns:
        array = table[col].combine_chunks()

        if pa.types.is_null(array.type):
            continue

        # Handle dictionary-encoded columns by decoding them first
        if pa.types.is_dictionary(array.type):
            array = array.dictionary_decode()

        try:
            min_val = pa.compute.min(array).as_py()
            max_val = pa.compute.max(array).as_py()
        except Exception:
            # Skip columns where stats cannot be computed
            continue

        if min_val is None or max_val is None:
            continue

        stats["fields"][col] = {
            "min": _normalize(min_val),
            "max": _normalize(max_val),
        }

    return stats


def merge_stats(
    existing: Dict[str, dict] | None,
    incoming: Dict[str, dict],
) -> Dict[str, dict]:
    """
    Merge min/max stats and sum record counts at partition level.
    """
    if not existing:
        return incoming

    merged = {
        "record_count": existing.get("record_count", 0) + incoming.get("record_count", 0),
        "fields": dict(existing.get("fields", {}))
    }

    for col, vals in incoming.get("fields", {}).items():
        if col not in merged["fields"]:
            merged["fields"][col] = vals
        else:
            current = merged["fields"][col]
            merged["fields"][col] = {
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
