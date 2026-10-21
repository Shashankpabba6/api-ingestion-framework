"""Turn JSON records into flat rows + a column -> type map, and evolve types safely.

* nested objects are flattened with `__` (address.city -> address__city)
* lists are stored as JSON text (one level of structure is plenty for a raw layer)
* types only ever *widen*: BOOLEAN/BIGINT -> DOUBLE -> VARCHAR. A column never narrows, so a
  stray "12.5" in an integer column can't break yesterday's data.
"""
from __future__ import annotations

import json
import re

ORDER = {"BOOLEAN": 0, "BIGINT": 1, "DOUBLE": 2, "VARCHAR": 3}


def normalize(name: str) -> str:
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    s = re.sub(r"[^0-9a-zA-Z_]+", "_", s).strip("_").lower()
    return s if s and not s[0].isdigit() else f"_{s}"


def flatten(rec: dict, prefix: str = "") -> dict:
    out = {}
    for k, v in rec.items():
        key = f"{prefix}{normalize(k)}"
        if isinstance(v, dict):
            out.update(flatten(v, f"{key}__"))
        elif isinstance(v, list):
            out[key] = json.dumps(v, separators=(",", ":"), sort_keys=True)
        else:
            out[key] = v
    return out


def type_of(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, bool):
        return "BOOLEAN"
    if isinstance(v, int):
        return "BIGINT"
    if isinstance(v, float):
        return "DOUBLE"
    return "VARCHAR"


def widen(a: str | None, b: str | None) -> str | None:
    if a is None:
        return b
    if b is None or a == b:
        return a
    # bool mixed with numbers isn't a numeric widening - fall back to text
    if "BOOLEAN" in (a, b):
        return "VARCHAR"
    return a if ORDER[a] > ORDER[b] else b


def infer(rows: list[dict]) -> dict[str, str]:
    cols: dict[str, str | None] = {}
    for r in rows:
        for k, v in r.items():
            cols[k] = widen(cols.get(k), type_of(v))
    return {k: (t or "VARCHAR") for k, t in cols.items()}


def merge_schemas(existing: dict[str, str], incoming: dict[str, str]) -> tuple[dict[str, str], list[str], dict[str, str]]:
    """Returns (final schema, columns to add, columns whose type must widen -> new type)."""
    final = dict(existing)
    added, widened = [], {}
    for col, t in incoming.items():
        if col not in final:
            final[col] = t
            added.append(col)
        else:
            w = widen(final[col], t)
            if w != final[col]:
                widened[col] = w
                final[col] = w
    return final, added, widened


def coerce(value, col_type: str):
    """Make a python value fit the (possibly widened) column type."""
    if value is None:
        return None
    if col_type == "VARCHAR" and not isinstance(value, str):
        return json.dumps(value) if isinstance(value, (dict, list)) else str(value).lower() if isinstance(value, bool) else str(value)
    if col_type == "DOUBLE" and isinstance(value, int) and not isinstance(value, bool):
        return float(value)
    return value
