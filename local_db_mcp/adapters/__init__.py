from __future__ import annotations

from typing import Any, Callable


def normalize_comment(raw: Any) -> str | None:
    return raw if isinstance(raw, str) and raw.strip() else None


def group_named(
    rows: list[list[Any]],
    *,
    flag_key: str,
    flag_fn: Callable[[Any], Any],
) -> list[dict[str, Any]]:
    grouped: dict[str, dict[str, Any]] = {}
    for name, flag, col in rows:
        entry = grouped.setdefault(
            str(name),
            {"name": str(name), flag_key: flag_fn(flag), "columns": []},
        )
        if col is not None:
            entry["columns"].append(str(col))
    return list(grouped.values())
