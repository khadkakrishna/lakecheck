"""SQL quoting and literal helpers. Pure Python, no dependencies on the rest of the package."""
from __future__ import annotations

import re
from typing import Any

_IDENT = re.compile(r"^[A-Za-z0-9_\-]+$")
_SELECT_ONLY = re.compile(r"^\s*(select|with)\b", re.IGNORECASE)


def quote_ident(name: str) -> str:
    """Backtick-quote one identifier (column, schema, table part)."""
    return "`" + name.replace("`", "``") + "`"


def quote_table(name: str) -> str:
    """Validate and quote `catalog.schema.table` (1-3 parts). Raises ValueError on anything else."""
    parts = name.split(".")
    if not 1 <= len(parts) <= 3 or not all(_IDENT.match(p) for p in parts):
        raise ValueError(f"Invalid table name: {name!r} (expected catalog.schema.table)")
    return ".".join(quote_ident(p) for p in parts)


def sql_literal(value: Any) -> str:
    """Single-quoted Spark SQL string literal with backslashes and quotes escaped."""
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def is_single_select(query: str) -> bool:
    """True for one SELECT / WITH statement (an optional trailing `;` is allowed)."""
    q = str(query).strip().rstrip(";")
    return ";" not in q and bool(_SELECT_ONLY.match(q))
