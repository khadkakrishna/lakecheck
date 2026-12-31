"""Row-level checks for in-flight DataFrames: annotate rows with violations and split good / bad.

Reuses the same rules, overrides and SQL conditions as the table-level runs, so one rule set drives
both the nightly report and the quarantine step inside a pipeline. Pure Python: it only builds SQL.

Only checks that can be decided per row are supported. Table-level checks (row counts, freshness of the
newest record, schema, anomalies, reference-table checks) are skipped and reported back.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import checks
from .rules import SEVERITIES, Rule, applicable_columns

ERRORS_COL = "_lakecheck_errors"
WARNINGS_COL = "_lakecheck_warnings"
_STRUCT = ("rule_id STRING, rule_name STRING, column STRING, severity STRING, "
           "dimension STRING, message STRING")

ROW_CHECKS = set(checks.CONDITIONS) | {"unique", "composite_unique", "sql_expression"}


@dataclass
class RowCondition:
    rule: Rule
    column: Optional[str]
    condition: str  # SQL boolean, TRUE when the row violates the rule
    name: str


@dataclass
class RowPlan:
    conditions: List[RowCondition]
    skipped: List[Tuple[str, str]]  # (rule_id, reason)


def _instances(overrides: Dict[str, Any], rule_id: str) -> List[Dict[str, Any]]:
    ov = overrides.get(rule_id)
    if ov is None:
        return [{}]
    return list(ov) if isinstance(ov, list) else [ov]


def _unique_condition(cols: Sequence[str], flt: Optional[str]) -> str:
    part = ", ".join(checks.quote_ident(c) for c in cols)
    # single column: NULLs are not duplicates (matches count(DISTINCT)); composite keys compare NULLs as equal
    not_null = f"{checks.quote_ident(cols[0])} IS NOT NULL" if len(cols) == 1 else "TRUE"
    if flt:
        return f"({flt}) AND {not_null} AND count(CASE WHEN {flt} THEN 1 END) OVER (PARTITION BY {part}) > 1"
    return f"{not_null} AND count(*) OVER (PARTITION BY {part}) > 1"


def plan_row_conditions(rules: Sequence[Rule], columns: Sequence[Dict[str, str]],
                        overrides: Dict[str, Any]) -> RowPlan:
    names = [c["name"] for c in columns]
    conds: List[RowCondition] = []
    skipped: List[Tuple[str, str]] = []

    for rule in rules:
        if rule.check not in ROW_CHECKS:
            skipped.append((rule.rule_id, f"'{rule.check}' is a table-level check"))
            continue
        for inst in _instances(overrides, rule.rule_id):
            if rule.applies_to.get("requires_override") and not inst:
                continue
            params = {**rule.params, **(inst.get("params") or {})}
            flt = inst.get("filter")
            explicit = inst.get("columns")
            label = params.get("name") or rule.name
            try:
                if rule.scope == "table":
                    if rule.check == "composite_unique":
                        cols = explicit or params.get("columns") or []
                        if not cols or any(c not in names for c in cols):
                            raise ValueError(f"composite_unique needs existing columns, got {cols}")
                        conds.append(RowCondition(rule, None, _unique_condition(cols, flt), label))
                    elif rule.check == "sql_expression":
                        if not params.get("expression"):
                            raise ValueError("sql_expression needs params.expression")
                        cond = f"NOT ({params['expression']})"
                        conds.append(RowCondition(rule, None, f"({cond}) AND ({flt})" if flt else cond, label))
                    continue
                targets = applicable_columns(rule, columns, explicit)
                for col in targets:
                    if col not in names:
                        raise ValueError(f"column {col!r} not found")
                    if rule.check == "unique":
                        cond = _unique_condition([col], flt)
                    else:
                        cond = checks.row_condition(rule.check, col, params, flt)
                    conds.append(RowCondition(rule, col, cond, label))
            except ValueError as e:
                skipped.append((rule.rule_id, str(e)))
    return RowPlan(conds, skipped)


def _lit(v: Optional[str]) -> str:
    return "CAST(NULL AS STRING)" if v is None else checks.sql_literal(v)


def violations_sql(conditions: Sequence[RowCondition]) -> str:
    """SQL expression: array<struct> of every violation on the row."""
    if not conditions:
        return f"CAST(array() AS ARRAY<STRUCT<{_STRUCT}>>)"
    items = [
        f"CASE WHEN {c.condition} THEN named_struct("
        f"'rule_id', {_lit(c.rule.rule_id)}, 'rule_name', {_lit(c.name)}, 'column', {_lit(c.column)}, "
        f"'severity', {_lit(c.rule.severity)}, 'dimension', {_lit(c.rule.dimension)}, "
        f"'message', {_lit(c.name + (' [' + c.column + ']' if c.column else ''))}) END"
        for c in conditions]
    return f"filter(array({', '.join(items)}), x -> x IS NOT NULL)"


def severity_rank_sql(field: str = "x.severity") -> str:
    return f"array_position(array({', '.join(checks.sql_literal(s) for s in SEVERITIES)}), {field})"


def split_columns_sql(all_col: str, fail_on: str) -> Tuple[str, str]:
    """(errors_expr, warnings_expr) from the all-violations column, split at severity `fail_on`."""
    if fail_on not in SEVERITIES:
        raise ValueError(f"fail_on must be one of {SEVERITIES}")
    rank = SEVERITIES.index(fail_on) + 1
    rk = severity_rank_sql()
    return (f"filter({all_col}, x -> {rk} >= {rank})", f"filter({all_col}, x -> {rk} < {rank})")
