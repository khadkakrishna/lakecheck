"""Declarative parameter specs for every check, and their validation. Pure Python.

Why: params used to be read with `.get()` and defaults, so a typo (`{"mn": 0}`), a wrong type
(`"max_fail_pct": "5"`) or an impossible value (`max_fail_pct: 150`, `min > max`) was silently ignored
or only failed at run time. Every check now declares the params it reads, and the same spec is used by
rule loading, `sync_pipelines()` / `run(overrides=...)`, and the engine (as a CONFIG_ERROR).
"""
from __future__ import annotations

import difflib
import re
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from .sql import is_single_select, quote_table


@dataclass(frozen=True)
class Param:
    kind: str                       # number | int | str | bool | str_list | list | str_map
                                    # | java_regex | py_regex | table | select
    min: Optional[float] = None     # inclusive bounds for number / int
    max: Optional[float] = None
    choices: Optional[Tuple[str, ...]] = None
    required: bool = False
    non_empty: bool = False         # for lists / strings


AGGS = ("mean", "stddev", "sum", "min", "max", "median")      # aggregate_between
SIDE_AGGS = ("count", "sum", "avg", "min", "max")              # aggregate_match
GRAINS = ("hour", "day", "week", "month")                       # missing_periods
DIRECTIONS = ("both", "high", "low")

_NAME = {"name": Param("str")}
_FAIL = {"max_fail_pct": Param("number", 0, 100)}
_BOUNDS = {"min": Param("number"), "max": Param("number")}
_ANOMALY = {"lookback_days": Param("int", 1), "z_threshold": Param("number", 0), "min_history": Param("int", 1),
            "min_abs_diff": Param("number", 0), "min_rel_diff": Param("number", 0),
            "direction": Param("str", choices=DIRECTIONS)}
_REF = {"ref_table": Param("table", required=True), "ref_where": Param("str")}


def _row(**extra: Param) -> Dict[str, Param]:
    return {**_FAIL, **extra}


SPECS: Dict[str, Dict[str, Param]] = {
    # row conditions (count of failing rows)
    "not_null": _row(), "not_empty": _row(), "non_negative": _row(), "positive": _row(),
    "no_nan_inf": _row(), "no_padding_whitespace": _row(), "valid_date_string": _row(),
    "future_timestamp": _row(), "sentinel_dates": _row(), "luhn": _row(), "valid_json": _row(),
    "unique": _row(),
    "in_range": _row(**_BOUNDS),
    "length_between": _row(min_length=Param("int", 0), max_length=Param("int", 0)),
    "regex_match": _row(pattern=Param("java_regex", required=True, non_empty=True)),
    "regex_not_match": _row(pattern=Param("java_regex", required=True, non_empty=True)),
    "accepted_values": _row(values=Param("list", required=True, non_empty=True)),
    "not_in_list": _row(values=Param("list", required=True, non_empty=True)),
    "record_freshness": _row(max_age_minutes=Param("number", 0), max_age_hours=Param("number", 0),
                             base_column=Param("str", non_empty=True)),
    # column aggregates
    "freshness": {"max_age_hours": Param("number", 0)},
    "distinct_count": {"min_distinct": Param("int", 0), "max_distinct": Param("int", 0)},
    "aggregate_between": {"agg": Param("str", choices=AGGS, required=True), **_BOUNDS},
    "missing_periods": {"grain": Param("str", choices=GRAINS), "max_missing": Param("int", 0)},
    "mean_anomaly": dict(_ANOMALY), "distinct_count_anomaly": dict(_ANOMALY),
    # table probes
    "sql_expression": _row(expression=Param("str", required=True, non_empty=True)),
    "aggregate_expression": {"expression": Param("str", required=True, non_empty=True), **_BOUNDS},
    "composite_unique": _row(columns=Param("str_list", non_empty=True)),
    # side queries
    "referential_integrity": _row(ref_table=Param("table", required=True),
                                  ref_column=Param("str", required=True, non_empty=True),
                                  broadcast_ref=Param("bool")),
    "row_count_match": {**_REF, "min_ratio": Param("number", 0), "max_ratio": Param("number", 0)},
    "aggregate_match": {**_REF, "agg": Param("str", choices=SIDE_AGGS), "column": Param("str", non_empty=True),
                        "ref_column": Param("str", non_empty=True), "group_by": Param("str_list"),
                        "ref_group_by": Param("str_list"), "abs_tolerance": Param("number", 0),
                        "rel_tolerance": Param("number", 0), "max_mismatches": Param("int", 0)},
    "outliers_mad": _row(k=Param("number", 0)),
    "custom_sql": {"query": Param("select", required=True), **_BOUNDS},
    # derived from base metrics / schema / history
    "row_count_min": {"min_rows": Param("int", 0)},
    "row_count_max": {"max_rows": Param("int", 0, required=True)},
    "row_count_change": {"max_drop_pct": Param("number", 0), "max_increase_pct": Param("number", 0)},
    "row_count_anomaly": dict(_ANOMALY), "null_pct_anomaly": dict(_ANOMALY),
    "schema_drift": {},
    "required_columns": {"columns": Param("str_list", non_empty=True), "types": Param("str_map")},
    "column_count_between": {"min": Param("int", 0), "max": Param("int", 0)},
    "column_name_pattern": {"pattern": Param("py_regex"), "forbidden_pattern": Param("py_regex")},
}

# at least one of these params must be set once rule defaults and overrides are merged
ONE_OF: Dict[str, Tuple[str, ...]] = {
    "in_range": ("min", "max"),
    "length_between": ("min_length", "max_length"),
    "column_name_pattern": ("pattern", "forbidden_pattern"),
}

# (low, high) pairs that must satisfy low <= high when both are set
ORDERED: Dict[str, Tuple[Tuple[str, str], ...]] = {
    "in_range": (("min", "max"),), "aggregate_between": (("min", "max"),),
    "aggregate_expression": (("min", "max"),), "custom_sql": (("min", "max"),),
    "column_count_between": (("min", "max"),),
    "length_between": (("min_length", "max_length"),),
    "distinct_count": (("min_distinct", "max_distinct"),),
    "row_count_match": (("min_ratio", "max_ratio"),),
}


def _hint(word: str, options: Iterable[str]) -> str:
    near = difflib.get_close_matches(str(word), list(options), n=1, cutoff=0.6)
    return f" (did you mean {near[0]!r}?)" if near else ""


def _is_number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _type_problem(key: str, spec: Param, v: Any, complete: bool = True) -> Tuple[Optional[str], Optional[str]]:
    """(error, warning) for one present, non-null value. Emptiness is only an error when `complete`."""
    k = spec.kind
    if not complete and v in ("", []) and spec.non_empty:
        return None, None  # rule defaults may hold an empty placeholder that overrides fill in
    if k in ("number", "int"):
        if not _is_number(v) or (k == "int" and not float(v).is_integer()):
            return f"{key!r} must be {'an integer' if k == 'int' else 'a number'}, got {v!r}", None
        if spec.min is not None and v < spec.min:
            return f"{key!r} must be >= {spec.min:g}, got {v!r}", None
        if spec.max is not None and v > spec.max:
            return f"{key!r} must be <= {spec.max:g}, got {v!r}", None
        return None, None
    if k == "bool":
        return (None if isinstance(v, bool) else f"{key!r} must be true or false, got {v!r}"), None
    if k == "str_list":
        if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
            return f"{key!r} must be a list of strings", None
        return (f"{key!r} must not be empty" if spec.non_empty and not v else None), None
    if k == "list":
        if not isinstance(v, list):
            return f"{key!r} must be a list", None
        return (f"{key!r} must not be empty" if spec.non_empty and not v else None), None
    if k == "str_map":
        ok = isinstance(v, dict) and all(isinstance(a, str) and isinstance(b, str) for a, b in v.items())
        return (None if ok else f"{key!r} must be an object of string -> string"), None
    if not isinstance(v, str):  # every remaining kind is a string
        return f"{key!r} must be a string, got {type(v).__name__}", None
    if spec.non_empty and not v.strip():
        return f"{key!r} must not be empty", None
    if spec.choices and v not in spec.choices:
        return f"{key!r} must be one of {list(spec.choices)}, got {v!r}{_hint(v, spec.choices)}", None
    if k == "table":
        try:
            quote_table(v)
        except ValueError as e:
            return f"{key!r}: {e}", None
    elif k == "select" and not is_single_select(v):
        return f"{key!r} must be a single SELECT / WITH statement", None
    elif k in ("py_regex", "java_regex"):
        try:
            re.compile(v)
        except re.error as e:
            if k == "py_regex":  # evaluated in Python, so this would fail at run time
                return f"{key!r} is not a valid regular expression: {e}", None
            # Spark uses Java regex; a few constructs (e.g. \p{Alpha}) are Java-only, so only warn
            return None, f"{key!r} does not compile as a Python regex ({e}); check it is valid Java regex"
    return None, None


def validate_params(check: str, params: Mapping[str, Any], *, complete: bool = True) -> Tuple[List[str], List[str]]:
    """(errors, warnings) for one check's params.

    complete=False checks types and names only, for rule defaults that an override completes later.
    complete=True also enforces required params, ONE_OF groups and min <= max ordering.
    """
    errors: List[str] = []
    warnings: List[str] = []
    spec = SPECS.get(check)
    if spec is None:
        return [f"unknown check {check!r}"], warnings
    allowed = {**_NAME, **spec}
    if not isinstance(params, Mapping):
        return ["params must be an object"], warnings
    for key, value in params.items():
        p = allowed.get(key)
        if p is None:
            errors.append(f"unknown param {key!r} for check {check!r}{_hint(key, allowed)}; "
                          f"allowed: {sorted(allowed)}")
            continue
        if value is None:
            continue  # null means "use the default / disabled"
        err, warn = _type_problem(key, p, value, complete)
        if err:
            errors.append(err)
        if warn:
            warnings.append(warn)
    if not complete or errors:
        return errors, warnings
    for key, p in spec.items():
        if p.required and params.get(key) in (None, "", []):
            errors.append(f"missing required param {key!r} for check {check!r}")
    group = ONE_OF.get(check)
    if group and all(params.get(k) is None for k in group):
        errors.append(f"check {check!r} needs at least one of params {list(group)}")
    for lo, hi in ORDERED.get(check, ()):
        if params.get(lo) is not None and params.get(hi) is not None and params[lo] > params[hi]:
            errors.append(f"{lo!r} ({params[lo]}) must be <= {hi!r} ({params[hi]})")
    if check == "aggregate_match":
        g, rg = params.get("group_by") or [], params.get("ref_group_by")
        if rg is not None and len(rg) != len(g):
            errors.append("'group_by' and 'ref_group_by' must have the same length")
    return errors, warnings


def max_lookback_days(params_list: Sequence[Mapping[str, Any]], default: int = 30) -> int:
    """Longest `lookback_days` requested by any anomaly rule instance (history must cover it)."""
    return max([int(p.get("lookback_days") or default) for p in params_list] or [default])
