"""Check catalogue: SQL builders and evaluators. Pure Python.

Check families
  column probes   one SQL aggregate per (rule, column), evaluated in the table's single scan
  table probes    one SQL aggregate per rule instance (sql_expression, composite_unique, ...)
  side queries    separate SQL needing a second table (referential_integrity, row_count_match)
  derived         computed from base metrics / schema / history (row counts, schema checks, anomalies)

Naming follows the common vocabulary of Great Expectations, Soda, Deequ, dbt, AWS Glue DQDL and
Databricks DQX so rules are easy to map from those tools.
"""
from __future__ import annotations

import json
import re
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .sql import is_single_select, quote_ident, quote_table, sql_literal

__all__ = ["quote_ident", "quote_table", "sql_literal"]  # re-exported for backwards compatibility


def _need(p: Dict[str, Any], *keys: str) -> None:
    missing = [k for k in keys if p.get(k) in (None, "", [])]
    if missing:
        raise ValueError(f"missing required param(s): {missing}")


# ---- row conditions: (quoted column, params) -> SQL boolean that is TRUE for a FAILING row ----
# Shared by the aggregate scan (count_if(cond)) and the row-level split() API.

def _in_range(c: str, p: Dict[str, Any]) -> str:
    conds = []
    if p.get("min") is not None:
        conds.append(f"{c} < {float(p['min'])!r}")
    if p.get("max") is not None:
        conds.append(f"{c} > {float(p['max'])!r}")
    if not conds:
        raise ValueError("in_range needs params.min and/or params.max")
    return f"{c} IS NOT NULL AND ({' OR '.join(conds)})"


def _length_between(c: str, p: Dict[str, Any]) -> str:
    conds = []
    if p.get("min_length") is not None:
        conds.append(f"length({c}) < {int(p['min_length'])}")
    if p.get("max_length") is not None:
        conds.append(f"length({c}) > {int(p['max_length'])}")
    if not conds:
        raise ValueError("length_between needs params.min_length and/or params.max_length")
    return f"{c} IS NOT NULL AND ({' OR '.join(conds)})"


def _in_list(p: Dict[str, Any]) -> str:
    _need(p, "values")
    return ", ".join(sql_literal(v) for v in p["values"])


def _accepted(c: str, p: Dict[str, Any]) -> str:
    return f"{c} IS NOT NULL AND cast({c} AS string) NOT IN ({_in_list(p)})"


def _not_in_list(c: str, p: Dict[str, Any]) -> str:
    # case-insensitive, whitespace-trimmed: catches 'N/A', ' null ', 'None' placeholders
    lowered = ", ".join(sql_literal(str(v).lower()) for v in (p.get("values") or []))
    if not lowered:
        raise ValueError("not_in_list needs a non-empty params.values")
    return f"lower(trim(cast({c} AS string))) IN ({lowered})"


def _regex(c: str, p: Dict[str, Any]) -> str:
    _need(p, "pattern")
    return f"{c} IS NOT NULL AND NOT (cast({c} AS string) rlike {sql_literal(p['pattern'])})"


def _regex_not(c: str, p: Dict[str, Any]) -> str:
    _need(p, "pattern")
    return f"{c} IS NOT NULL AND cast({c} AS string) rlike {sql_literal(p['pattern'])}"


def _record_freshness(c: str, p: Dict[str, Any]) -> str:
    """Record is too old: now - ts > SLA, or (base_column - ts) > SLA for an event->ingest lag."""
    seconds = float(p["max_age_minutes"]) * 60 if p.get("max_age_minutes") is not None \
        else float(p.get("max_age_hours", 24)) * 3600
    base = (f"unix_timestamp(cast({quote_ident(p['base_column'])} AS timestamp))" if p.get("base_column")
            else "unix_timestamp(current_timestamp())")
    return f"{c} IS NOT NULL AND ({base} - unix_timestamp(cast({c} AS timestamp))) > {seconds!r}"


def _luhn(c: str, p: Dict[str, Any]) -> str:
    """Not 12-19 digits (spaces / dashes ignored), or the Luhn check digit is wrong (mistyped card numbers)."""
    d = f"regexp_replace(cast({c} AS string), '[ -]', '')"
    doubled = ("transform(reverse(split({d}, '')), (x, i) -> CASE WHEN i % 2 = 1 "
               "THEN cast(x AS int) * 2 - CASE WHEN cast(x AS int) > 4 THEN 9 ELSE 0 END "
               "ELSE cast(x AS int) END)").format(d=d)
    # CASE short-circuits, so non-digit values never reach cast(x AS int) (safe under ANSI mode)
    return (f"{c} IS NOT NULL AND trim(cast({c} AS string)) != '' AND CASE "
            f"WHEN NOT ({d} rlike '^[0-9]{{12,19}}$') THEN TRUE "
            f"ELSE aggregate({doubled}, 0, (acc, y) -> acc + y) % 10 != 0 END")


CONDITIONS: Dict[str, Callable[[str, Dict[str, Any]], str]] = {
    "not_null": lambda c, p: f"{c} IS NULL",
    "not_empty": lambda c, p: f"trim(cast({c} AS string)) = ''",
    "non_negative": lambda c, p: f"{c} < 0",
    "positive": lambda c, p: f"{c} <= 0",
    "no_nan_inf": lambda c, p: (f"isnan(cast({c} AS double)) OR "
                                f"cast({c} AS double) IN (double('Infinity'), double('-Infinity'))"),
    "in_range": _in_range,
    "length_between": _length_between,
    "regex_match": _regex,
    "regex_not_match": _regex_not,
    "accepted_values": _accepted,
    "not_in_list": _not_in_list,
    "no_padding_whitespace": lambda c, p: f"{c} IS NOT NULL AND cast({c} AS string) != trim(cast({c} AS string))",
    "valid_date_string": lambda c, p: (f"{c} IS NOT NULL AND trim({c}) != '' AND "
                                       f"try_to_timestamp(cast({c} AS string)) IS NULL"),
    "future_timestamp": lambda c, p: f"cast({c} AS timestamp) > current_timestamp()",
    "sentinel_dates": lambda c, p: f"cast({c} AS date) IN ('1900-01-01', '1970-01-01', '0001-01-01', '9999-12-31')",
    "record_freshness": _record_freshness,
    "luhn": _luhn,
    # get_json_object returns NULL for malformed / truncated JSON (it does not reject trailing text)
    "valid_json": lambda c, p: (f"{c} IS NOT NULL AND trim(cast({c} AS string)) != '' AND "
                                f"get_json_object(cast({c} AS string), '$') IS NULL"),
}


def _count_if(cond: str) -> str:
    return f"count_if({cond})"


_AGGS = {  # whitelisted aggregates -> expression template; all numeric via double
    "mean": "avg(cast({c} AS double))",
    "stddev": "stddev_pop(cast({c} AS double))",
    "sum": "sum(cast({c} AS double))",
    "min": "min(cast({c} AS double))",
    "max": "max(cast({c} AS double))",
    "median": "percentile_approx(cast({c} AS double), 0.5)",
}


def _aggregate(c: str, p: Dict[str, Any]) -> str:
    agg = p.get("agg")
    if agg not in _AGGS:
        raise ValueError(f"params.agg must be one of {sorted(_AGGS)}")
    return _AGGS[agg].format(c=c)


def _missing_periods(c: str, p: Dict[str, Any]) -> str:
    """Number of empty hour/day/week/month buckets between the column's first and last value."""
    grain = p.get("grain") or "day"
    ts = f"cast({c} AS timestamp)"
    if grain == "hour":
        b = f"date_trunc('HOUR', {ts})"
        span = f"cast(round((unix_timestamp(max({b})) - unix_timestamp(min({b}))) / 3600) AS bigint)"
    elif grain == "day":
        b = f"cast({c} AS date)"
        span = f"datediff(max({b}), min({b}))"
    elif grain == "week":
        b = f"cast(date_trunc('WEEK', {ts}) AS date)"
        span = f"cast(datediff(max({b}), min({b})) / 7 AS bigint)"
    elif grain == "month":
        b = f"trunc(cast({c} AS date), 'MM')"
        span = f"cast(months_between(max({b}), min({b})) AS bigint)"
    else:
        raise ValueError("params.grain must be one of ['hour', 'day', 'week', 'month']")
    return f"({span} + 1 - count(DISTINCT {b}))"


# column probes that are not simple row conditions: (quoted column, params) -> SQL aggregate
COLUMN_PROBES: Dict[str, Callable[[str, Dict[str, Any]], str]] = {
    "unique": lambda c, p: f"(count({c}) - count(DISTINCT {c}))",
    "freshness": lambda c, p: f"timestampdiff(HOUR, cast(max({c}) AS timestamp), current_timestamp())",
    "distinct_count": lambda c, p: f"approx_count_distinct({c})",
    "aggregate_between": _aggregate,
    "missing_periods": _missing_periods,
    # history-compared value probes (see ANOMALY_PROBES)
    "mean_anomaly": lambda c, p: _AGGS["mean"].format(c=c),
    "distinct_count_anomaly": lambda c, p: f"approx_count_distinct({c})",
}

# probe checks whose observed value is compared with history -> metric name stored in lakecheck_metrics
ANOMALY_PROBES = {"mean_anomaly": "mean", "distinct_count_anomaly": "distinct_count"}


def is_column_probe(check: str) -> bool:
    return check in CONDITIONS or check in COLUMN_PROBES


def row_condition(check: str, column: str, params: Dict[str, Any], flt: Optional[str] = None) -> str:
    """SQL boolean, TRUE when the row FAILS the check. `flt` restricts the check to matching rows."""
    cond = CONDITIONS[check](quote_ident(column), params)
    return f"({cond}) AND ({flt})" if flt else cond


# ---- table probes: (params, existing column names) -> SQL aggregate --------------------------

def _sql_expression(p: Dict[str, Any], cols: Sequence[str], flt: Optional[str] = None) -> str:
    _need(p, "expression")
    cond = f"NOT ({p['expression']})"  # rows where the expression is NULL are ignored
    return _count_if(f"({cond}) AND ({flt})" if flt else cond)


def _aggregate_expression(p: Dict[str, Any], cols: Sequence[str], flt: Optional[str] = None) -> str:
    if flt:
        raise ValueError("filter is not supported for aggregate_expression; use the table where_clause")
    _need(p, "expression")
    return f"cast(({p['expression']}) AS double)"


def _composite_unique(p: Dict[str, Any], cols: Sequence[str], flt: Optional[str] = None) -> str:
    _need(p, "columns")
    if flt:
        raise ValueError("filter is not supported for composite_unique; use the table where_clause")
    unknown = [c for c in p["columns"] if c not in cols]
    if unknown:
        raise ValueError(f"column(s) not found: {unknown}")
    fields = ", ".join(quote_ident(c) for c in p["columns"])
    return f"(count(*) - count(DISTINCT struct({fields})))"


TABLE_PROBES: Dict[str, Callable[..., str]] = {
    "sql_expression": _sql_expression,
    "aggregate_expression": _aggregate_expression,
    "composite_unique": _composite_unique,
}

# ---- side queries (need a second table) --------------------------------------------------------


_SIDE_AGGS = {"count": "count({c})", "sum": "sum(cast({c} AS double))", "avg": "avg(cast({c} AS double))",
              "min": "min(cast({c} AS double))", "max": "max(cast({c} AS double))"}


def _side_agg(agg: str, column: Optional[str]) -> str:
    if agg not in _SIDE_AGGS:
        raise ValueError(f"params.agg must be one of {sorted(_SIDE_AGGS)}")
    if column in (None, "", "*"):
        if agg != "count":
            raise ValueError(f"agg {agg!r} needs a column")
        return "count(*)"
    return _SIDE_AGGS[agg].format(c=quote_ident(column))


def _aggregate_match_sql(qtable: str, where: str, p: Dict[str, Any]) -> str:
    _need(p, "ref_table")
    agg = p.get("agg", "count" if not p.get("column") else "sum")
    col = p.get("column")
    ref_col = p.get("ref_column") or col
    groups = list(p.get("group_by") or [])
    ref_groups = list(p.get("ref_group_by") or groups)
    if len(ref_groups) != len(groups):
        raise ValueError("group_by and ref_group_by must have the same length")
    abs_tol, rel_tol = float(p.get("abs_tolerance", 0)), float(p.get("rel_tolerance", 0))
    where_sql = f" WHERE {where}" if where else ""
    ref_where = f" WHERE {p['ref_where']}" if p.get("ref_where") else ""

    def sub(table: str, cols: List[str], col_: Optional[str], w: str) -> str:
        keys = "".join(f"{quote_ident(g)} AS g{i}, " for i, g in enumerate(cols))
        group = f" GROUP BY {', '.join(quote_ident(g) for g in cols)}" if cols else ""
        return f"(SELECT {keys}{_side_agg(agg, col_)} AS v FROM {table}{w}{group})"

    on = " AND ".join(f"a.g{i} <=> b.g{i}" for i in range(len(groups))) or "TRUE"
    return (f"SELECT count(*) FROM {sub(qtable, groups, col, where_sql)} a "
            f"FULL OUTER JOIN {sub(quote_table(p['ref_table']), ref_groups, ref_col, ref_where)} b ON {on} "
            f"WHERE NOT (a.v <=> b.v) AND (a.v IS NULL OR b.v IS NULL OR "
            f"abs(a.v - b.v) > greatest({abs_tol!r}, {rel_tol!r} * abs(b.v)))")


def _outliers_sql(qtable: str, where: str, column: str, p: Dict[str, Any]) -> str:
    """Rows beyond median +/- k*MAD (median absolute deviation). A zero MAD means no spread, so no outliers."""
    c = quote_ident(column)
    k = float(p.get("k", 3.5))
    scope = f"{c} IS NOT NULL" + (f" AND ({where})" if where else "")
    return (f"WITH s AS (SELECT cast({c} AS double) AS x FROM {qtable} WHERE {scope}), "
            f"m AS (SELECT percentile_approx(x, 0.5) AS med FROM s), "
            f"d AS (SELECT m.med AS med, percentile_approx(abs(s.x - m.med), 0.5) AS mad FROM s CROSS JOIN m GROUP BY m.med) "
            f"SELECT count_if(d.mad > 0 AND abs(s.x - d.med) > {k!r} * d.mad) FROM s CROSS JOIN d")


def build_side_query(check: str, qtable: str, where: str, column: Optional[str],
                     params: Dict[str, Any], total: int) -> str:
    if check in ("referential_integrity", "outliers_mad") and not column:
        raise ValueError(f"{check} needs a column")
    if check == "referential_integrity":
        _need(params, "ref_table", "ref_column")
        c = quote_ident(column)  # type: ignore[arg-type]  # checked above
        scope = f"{c} IS NOT NULL" + (f" AND ({where})" if where else "")
        hint = "/*+ BROADCAST(b) */ " if params.get("broadcast_ref") else ""  # for small reference tables
        return (f"SELECT {hint}count(*) FROM (SELECT {c} AS k FROM {qtable} WHERE {scope}) a "
                f"LEFT ANTI JOIN {quote_table(params['ref_table'])} b "
                f"ON a.k = b.{quote_ident(params['ref_column'])}")
    if check == "row_count_match":
        _need(params, "ref_table")
        where_ref = f" WHERE {params['ref_where']}" if params.get("ref_where") else ""
        return f"SELECT count(*) FROM {quote_table(params['ref_table'])}{where_ref}"
    if check == "aggregate_match":
        return _aggregate_match_sql(qtable, where, params)
    if check == "outliers_mad":
        return _outliers_sql(qtable, where, column, params)  # type: ignore[arg-type]  # checked above
    if check == "custom_sql":
        _need(params, "query")
        if not is_single_select(params["query"]):
            raise ValueError("custom_sql must be a single SELECT / WITH statement")
        q = str(params["query"]).strip().rstrip(";")
        scoped = f"(SELECT * FROM {qtable}" + (f" WHERE {where}" if where else "") + ") AS _lakecheck_t"
        return q.replace("{table}", scoped)
    raise ValueError(f"No side query for {check!r}")


SIDE_CHECKS = {"referential_integrity", "row_count_match", "aggregate_match", "outliers_mad", "custom_sql"}

# ---- derived checks (no SQL of their own) ------------------------------------------------------
DERIVED = {"row_count_min", "row_count_max", "row_count_anomaly", "row_count_change",
           "null_pct_anomaly", "schema_drift", "required_columns", "column_count_between",
           "column_name_pattern"}

COUNT_CHECKS = {"not_null", "not_empty", "non_negative", "positive", "no_nan_inf", "in_range",
                "length_between", "regex_match", "regex_not_match", "accepted_values", "not_in_list",
                "no_padding_whitespace", "valid_date_string", "future_timestamp", "sentinel_dates",
                "unique", "sql_expression", "composite_unique", "referential_integrity", "record_freshness",
                "outliers_mad", "luhn", "valid_json"}

KNOWN_CHECKS = set(CONDITIONS) | set(COLUMN_PROBES) | set(TABLE_PROBES) | SIDE_CHECKS | DERIVED


def build_column_probe(check: str, column: str, params: Dict[str, Any], flt: Optional[str] = None) -> str:
    """SQL aggregate for the single table scan. `flt` limits row-level checks to rows matching a condition."""
    if check in CONDITIONS:
        return _count_if(row_condition(check, column, params, flt))
    if flt:
        if check == "unique":
            c = quote_ident(column)
            return f"(count(CASE WHEN {flt} THEN {c} END) - count(DISTINCT CASE WHEN {flt} THEN {c} END))"
        raise ValueError(f"filter is only supported for row-level checks, not {check!r}")
    return COLUMN_PROBES[check](quote_ident(column), params)


def build_table_probe(check: str, params: Dict[str, Any], columns: Sequence[str], flt: Optional[str] = None) -> str:
    return TABLE_PROBES[check](params, columns, flt)


def _between(observed: Optional[float], p: Dict[str, Any], what: str) -> Tuple[bool, str, str]:
    lo, hi = p.get("min"), p.get("max")
    expected = f"{lo if lo is not None else '-inf'} <= {what} <= {hi if hi is not None else 'inf'}"
    if observed is None:
        return True, expected, f"{what} could not be computed (no non-null values)"
    bad = (lo is not None and observed < float(lo)) or (hi is not None and observed > float(hi))
    return bad, expected, f"{what} = {observed:.4g}, expected {expected}"


def evaluate_probe(check: str, observed: Optional[float], total: int,
                   params: Dict[str, Any]) -> Tuple[bool, str, str]:
    """(breached, expected_description, message) for any probe / side-query check."""
    if check in COUNT_CHECKS:
        fails = int(observed or 0)
        pct = (fails / total * 100.0) if total else 0.0
        limit = float(params.get("max_fail_pct", 0))
        return pct > limit, f"fail_pct <= {limit}", f"{fails} of {total} rows failed ({pct:.2f}%, limit {limit}%)"
    if check == "freshness":
        limit = float(params.get("max_age_hours", 24))
        if observed is None:
            return True, f"age_hours <= {limit}", "no non-null values; cannot determine freshness"
        return observed > limit, f"age_hours <= {limit}", f"latest value is {int(observed)}h old (limit {limit}h)"
    if check == "distinct_count":
        lo = params.get("min_distinct", 2)
        hi = params.get("max_distinct")
        n = int(observed or 0)
        too_few = lo is not None and total > 1 and n < int(lo)
        too_many = hi is not None and n > int(hi)
        return (too_few or too_many, f"{lo if lo is not None else 0} <= distinct <= {hi if hi is not None else 'inf'}",
                f"{n} distinct value(s)")
    if check == "missing_periods":
        grain, limit = params.get("grain") or "day", int(params.get("max_missing", 0))
        expected = f"missing {grain}s <= {limit}"
        if observed is None:
            return False, expected, "no non-null values; nothing to check"
        n = int(observed)
        return n > limit, expected, f"{n} {grain}(s) with no rows between the first and last value (limit {limit})"
    if check in ("aggregate_between", "aggregate_expression", "custom_sql"):
        return _between(observed, params, params.get("agg") or params.get("name") or "value")
    if check == "aggregate_match":
        n, limit = int(observed or 0), int(params.get("max_mismatches", 0))
        return n > limit, f"mismatching groups <= {limit}", f"{n} group(s) differ from {params.get('ref_table')}"
    if check == "row_count_match":
        ref = int(observed or 0)
        if ref == 0:
            return total != 0, "row counts equal", f"{total} rows vs reference {ref}"
        ratio = total / ref
        lo, hi = float(params.get("min_ratio", 0.99)), float(params.get("max_ratio", 1.01))
        return not (lo <= ratio <= hi), f"{lo} <= ratio <= {hi}", f"{total} rows vs reference {ref} (ratio {ratio:.3f})"
    raise ValueError(f"No evaluator for check {check!r}")


# ---- schema helpers -------------------------------------------------------------------------

def schema_signature(columns: list) -> str:
    return json.dumps({c["name"]: c["type"] for c in sorted(columns, key=lambda c: c["name"])})


def schema_diff(old_sig: str, new_sig: str) -> Optional[str]:
    """Human-readable diff between two signatures, None if identical."""
    if old_sig == new_sig:
        return None
    old, new = json.loads(old_sig), json.loads(new_sig)
    added = sorted(set(new) - set(old))
    removed = sorted(set(old) - set(new))
    retyped = sorted(c for c in set(old) & set(new) if old[c] != new[c])
    bits = []
    if added:
        bits.append(f"added={added}")
    if removed:
        bits.append(f"removed={removed}")
    if retyped:
        bits.append("retyped=" + str([f"{c}: {old[c]}->{new[c]}" for c in retyped]))
    return "; ".join(bits)


def schema_problems(check: str, columns: Sequence[Dict[str, str]], p: Dict[str, Any]) -> Optional[str]:
    """Schema-only checks. Return a problem description, or None if the schema is fine."""
    names = [c["name"] for c in columns]
    if check == "required_columns":
        _need(p, "columns")
        missing = [c for c in p["columns"] if c not in names]
        wrong = []
        for want, have in (p.get("types") or {}).items():
            got = next((c["type"] for c in columns if c["name"] == want), None)
            if got is not None and got != have:
                wrong.append(f"{want}: {got} (expected {have})")
        bits = ([f"missing columns {missing}"] if missing else []) + ([f"wrong types {wrong}"] if wrong else [])
        return "; ".join(bits) or None
    if check == "column_count_between":
        n, lo, hi = len(names), p.get("min"), p.get("max")
        if (lo is not None and n < int(lo)) or (hi is not None and n > int(hi)):
            return f"{n} columns, expected between {lo} and {hi}"
        return None
    if check == "column_name_pattern":
        must, forbidden = p.get("pattern"), p.get("forbidden_pattern")
        if not must and not forbidden:
            raise ValueError("column_name_pattern needs params.pattern and/or params.forbidden_pattern")
        bad = [n for n in names
               if (must and not re.search(must, n)) or (forbidden and re.search(forbidden, n, re.IGNORECASE))]
        return f"{len(bad)} column name(s) violate the naming rule: {bad[:10]}" if bad else None
    raise ValueError(f"No schema check {check!r}")
