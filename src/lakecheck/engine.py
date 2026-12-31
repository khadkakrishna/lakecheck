"""Per-table evaluation engine. Spark-free: SQL executors are injected."""
from __future__ import annotations

import json
from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from . import anomaly, checks
from .rules import Rule, applicable_columns

ISSUE_RULE_BREACH = "RULE_BREACH"
ISSUE_ANOMALY = "ANOMALY"
ISSUE_CONFIG_ERROR = "CONFIG_ERROR"
ISSUE_EXECUTION_ERROR = "EXECUTION_ERROR"


@dataclass
class Issue:
    run_id: str
    run_ts: datetime
    pipeline_name: str
    table_name: str
    column_name: Optional[str]
    rule_id: str
    rule_name: str
    check_type: str
    issue_type: str
    severity: str
    observed_value: Optional[float]
    expected: Optional[str]
    failed_count: Optional[int]
    total_count: Optional[int]
    message: str
    dimension: str = ""

    def asdict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class CheckResult:
    """One evaluated check (pass or fail). Feeds the scorecard; failures also become Issues."""
    run_id: str
    run_ts: datetime
    pipeline_name: str
    table_name: str
    column_name: Optional[str]
    rule_id: str
    dimension: str
    score: float  # 0-100 quality score: 100 - fail_pct for row-level checks, else 100 (pass) / 0 (fail)
    passed: bool


@dataclass
class Metric:
    run_id: str
    run_ts: datetime
    table_name: str
    column_name: str  # "" for table level
    metric: str
    value: Optional[float]
    value_str: Optional[str] = None


@dataclass
class History:
    """Prior-run metrics for one table, oldest -> newest, excluding today."""
    numeric: Dict[Tuple[str, str], List[float]] = field(default_factory=dict)  # (column, metric) -> values
    schema_signature: Optional[str] = None  # most recent previous signature


@dataclass
class RunContext:
    run_id: str
    run_ts: datetime
    pipeline_name: str


@dataclass
class _Plan:
    rule: Rule
    column: Optional[str]
    params: Dict[str, Any]
    alias: Optional[str] = None  # set for probes (single scan)
    side_sql: Optional[str] = None  # set for side queries
    denom_alias: Optional[str] = None  # filtered row count when the rule has a `filter`


QueryFn = Callable[[Dict[str, str]], Dict[str, Any]]  # alias -> SQL expr  =>  alias -> value
SqlFn = Callable[[str], Any]  # full SQL => first value of first row


def _instances(overrides: Dict[str, Any], rule_id: str) -> List[Dict[str, Any]]:
    """Override for a rule may be one object or a list (same rule applied several times)."""
    ov = overrides.get(rule_id)
    if ov is None:
        return [{}]
    return list(ov) if isinstance(ov, list) else [ov]


def _label(rule: Rule, params: Dict[str, Any]) -> str:
    return params.get("name") or rule.name


def _validate_param_columns(params: Dict[str, Any], col_names: Sequence[str], table: str) -> None:
    """Columns named inside params must exist, or the whole scan would fail on one bad rule."""
    named = [params.get("base_column"), params.get("column")] + list(params.get("group_by") or [])
    for c in named:
        if c and c != "*" and c not in col_names:
            raise ValueError(f"Column {c!r} not found in {table}")


def _first_line(e: BaseException, n: int = 300) -> str:
    return f"{type(e).__name__}: {(str(e).strip().splitlines() or [''])[0][:n]}"


def evaluate_table(
    ctx: RunContext,
    table: str,
    columns: Sequence[Dict[str, str]],
    rules: Sequence[Rule],
    overrides: Dict[str, Any],
    run_query: QueryFn,
    history: History,
    run_sql: Optional[SqlFn] = None,
    where: str = "",
) -> Tuple[List[Issue], List[Metric], List[CheckResult]]:
    issues: List[Issue] = []
    results: List[CheckResult] = []
    metric_map: Dict[Tuple[str, str], Metric] = {}  # (column, metric) -> latest; dedupes shared probes
    col_names = [c["name"] for c in columns]
    qtable = checks.quote_table(table)

    def issue(rule: Rule, column: Optional[str], itype: str, message: str, *, observed=None,
              expected=None, failed=None, total=None, params: Optional[Dict[str, Any]] = None) -> None:
        name = _label(rule, params or {})
        issues.append(Issue(ctx.run_id, ctx.run_ts, ctx.pipeline_name, table, column, rule.rule_id,
                            name, rule.check, itype, rule.severity, observed, expected, failed, total,
                            message, rule.dimension))

    def record(rule: Rule, column: Optional[str], score: float, passed: bool) -> None:
        results.append(CheckResult(ctx.run_id, ctx.run_ts, ctx.pipeline_name, table, column, rule.rule_id,
                                   rule.dimension, round(max(0.0, min(100.0, score)), 4), passed))

    def metric(column: str, name: str, value: Optional[float], value_str: Optional[str] = None) -> None:
        metric_map[(column, name)] = Metric(ctx.run_id, ctx.run_ts, table, column, name, value, value_str)

    # 1. plan: base probes + rule probes -----------------------------------------------------
    exprs: Dict[str, str] = {"row_count": "count(*)"}
    for i, c in enumerate(columns):
        exprs[f"nulls_{i}"] = f"count_if({checks.quote_ident(c['name'])} IS NULL)"
    null_alias = {c["name"]: f"nulls_{i}" for i, c in enumerate(columns)}

    probe_alias: Dict[str, str] = {}  # sql expr -> alias (dedupe identical probes)
    plans: List[_Plan] = []

    def alias_for(expr: str) -> str:
        alias = probe_alias.setdefault(expr, f"p{len(probe_alias)}")
        exprs[alias] = expr
        return alias

    def add_probe(rule: Rule, col: Optional[str], params: Dict[str, Any], expr: str,
                  flt: Optional[str] = None) -> None:
        denom = alias_for(f"count_if({flt})") if flt else None
        plans.append(_Plan(rule, col, params, alias=alias_for(expr), denom_alias=denom))

    for rule in rules:
        for inst in _instances(overrides, rule.rule_id):
            if rule.applies_to.get("requires_override") and not inst:
                continue  # selected but not configured for this table -> skip quietly
            params = {**rule.params, **(inst.get("params") or {})}
            explicit = inst.get("columns")
            flt = inst.get("filter")
            if rule.scope == "table":
                if explicit:
                    params["columns"] = explicit
                targets: List[Optional[str]] = [None]
            else:
                targets = list(applicable_columns(rule, columns, explicit))
                if rule.applies_to.get("requires_explicit_columns") and not targets:
                    continue
            for col in targets:
                try:
                    if col is not None and col not in col_names:
                        raise ValueError(f"Column {col!r} not found in {table}")
                    _validate_param_columns(params, col_names, table)
                    if checks.is_column_probe(rule.check):
                        add_probe(rule, col, params, checks.build_column_probe(rule.check, col, params, flt), flt)
                    elif rule.check in checks.TABLE_PROBES:
                        add_probe(rule, col, params,
                                  checks.build_table_probe(rule.check, params, col_names, flt), flt)
                    elif flt:
                        raise ValueError(f"filter is not supported for check {rule.check!r}")
                    elif rule.check in checks.SIDE_CHECKS:
                        if run_sql is None:
                            raise ValueError("this runner does not support side-query checks")
                        # total is unknown until the scan runs; the SQL does not depend on it
                        plans.append(_Plan(rule, col, params, side_sql=checks.build_side_query(
                            rule.check, qtable, where, col, params, 0)))
                    else:
                        plans.append(_Plan(rule, col, params))
                except ValueError as e:
                    issue(rule, col, ISSUE_CONFIG_ERROR, str(e), params=params)

    # 2. execute: one scan, then side queries -------------------------------------------------
    bad_probes: Dict[str, str] = {}
    try:
        values = run_query(exprs)
    except Exception:
        # One invalid expression must not fail the whole table: rerun base metrics, then each probe alone.
        base = {k: v for k, v in exprs.items() if k == "row_count" or k.startswith("nulls_")}
        values = dict(run_query(base))  # if even this fails, the table itself is the problem -> propagate
        for alias, expr in exprs.items():
            if alias in base:
                continue
            try:
                values.update(run_query({alias: expr}))
            except Exception as e:
                bad_probes[alias] = _first_line(e)
    total = int(values.get("row_count") or 0)

    metric("", "row_count", float(total))
    null_pct: Dict[str, float] = {}
    for c in columns:
        n = int(values.get(null_alias[c["name"]]) or 0)
        null_pct[c["name"]] = (n / total * 100.0) if total else 0.0
        metric(c["name"], "null_pct", null_pct[c["name"]])
    signature = checks.schema_signature(list(columns))
    metric("", "schema_signature", None, signature)

    # 3. evaluate ---------------------------------------------------------------------------
    def check_anomaly(p: _Plan, key: Tuple[str, str], value: Optional[float], label: str) -> None:
        """Records a pass/fail result only once enough history exists to judge."""
        window = int(p.params.get("lookback_days", 30))
        res = anomaly.detect(
            value, history.numeric.get(key, [])[-window:],
            z_threshold=float(p.params.get("z_threshold", 3.0)),
            min_history=int(p.params.get("min_history", 7)),
            min_abs_diff=float(p.params.get("min_abs_diff", 0.0)),
            min_rel_diff=float(p.params.get("min_rel_diff", 0.0)),
            direction=p.params.get("direction", "both"),
        )
        if value is not None and res.n_history >= max(int(p.params.get("min_history", 7)), 2):
            record(p.rule, p.column, 0.0 if res.is_anomaly else 100.0, not res.is_anomaly)
        if res.is_anomaly:
            z = "inf" if res.z in (float("inf"), float("-inf")) else f"{res.z:.1f}"
            issue(p.rule, p.column, ISSUE_ANOMALY,
                  f"{label} = {value:.4g}; history mean {res.mean:.4g} ± {res.std:.4g} (z={z}, n={res.n_history})",
                  observed=value, expected=f"mean {res.mean:.4g}, |z| <= {p.params.get('z_threshold', 3.0)}",
                  total=total, params=p.params)

    for p in plans:
        chk, col, rule = p.rule.check, p.column, p.rule
        failed_alias = next((a for a in (p.alias, p.denom_alias) if a in bad_probes), None)
        if failed_alias:
            issue(rule, col, ISSUE_CONFIG_ERROR, f"SQL error: {bad_probes[failed_alias]}", params=p.params)
            continue
        try:
            if p.alias is not None or p.side_sql is not None:
                if p.side_sql is not None:
                    observed = run_sql(p.side_sql)  # type: ignore[misc]
                else:
                    observed = values.get(p.alias)
                observed = None if observed is None else float(observed)
                mname = checks.ANOMALY_PROBES.get(chk) or (p.params.get("agg") if chk == "aggregate_between"
                                                           else None) or p.params.get("name") or chk
                metric(col or "", mname, observed)

                if chk in checks.ANOMALY_PROBES:
                    check_anomaly(p, (col or "", mname), observed, f"{mname} of {col}")
                    continue
                den = int(values.get(p.denom_alias) or 0) if p.denom_alias else total
                breached, expected, msg = checks.evaluate_probe(chk, observed, den, p.params)
                if chk in checks.COUNT_CHECKS:
                    if den:
                        record(rule, col, 100.0 - (observed or 0.0) / den * 100.0, not breached)
                else:
                    record(rule, col, 0.0 if breached else 100.0, not breached)
                if breached:
                    failed = int(observed) if chk in checks.COUNT_CHECKS and observed is not None else None
                    issue(rule, col, ISSUE_RULE_BREACH, msg, observed=observed, expected=expected,
                          failed=failed, total=den, params=p.params)

            elif chk == "row_count_min":
                lo = int(p.params.get("min_rows", 1))
                record(rule, None, 0.0 if total < lo else 100.0, total >= lo)
                if total < lo:
                    issue(rule, None, ISSUE_RULE_BREACH, f"row count {total} < minimum {lo}",
                          observed=float(total), expected=f"row_count >= {lo}", total=total, params=p.params)

            elif chk == "row_count_max":
                hi = int(p.params.get("max_rows", 0))
                record(rule, None, 0.0 if total > hi else 100.0, total <= hi)
                if total > hi:
                    issue(rule, None, ISSUE_RULE_BREACH, f"row count {total} > maximum {hi}",
                          observed=float(total), expected=f"row_count <= {hi}", total=total, params=p.params)

            elif chk == "row_count_anomaly":
                check_anomaly(p, ("", "row_count"), float(total), "row count")

            elif chk == "null_pct_anomaly":
                check_anomaly(p, (col, "null_pct"), null_pct[col], f"null % of {col}")

            elif chk == "row_count_change":  # day-over-day, works from the second run
                prev = history.numeric.get(("", "row_count"), [])
                if prev and prev[-1] > 0:
                    change = (total - prev[-1]) / prev[-1] * 100.0
                    drop, rise = float(p.params.get("max_drop_pct", 50)), p.params.get("max_increase_pct")
                    bad = change < -drop or (rise is not None and change > float(rise))
                    record(rule, None, 0.0 if bad else 100.0, not bad)
                    if bad:
                        issue(rule, None, ISSUE_ANOMALY,
                              f"row count {total} vs previous run {int(prev[-1])} ({change:+.1f}%)",
                              observed=change, expected=f"-{drop}% <= change <= {rise if rise is not None else 'inf'}%",
                              total=total, params=p.params)

            elif chk == "schema_drift":
                if history.schema_signature is not None:
                    diff = checks.schema_diff(history.schema_signature, signature)
                    record(rule, None, 0.0 if diff else 100.0, not diff)
                    if diff:
                        issue(rule, None, ISSUE_ANOMALY, f"schema changed: {diff}", expected="schema unchanged",
                              params=p.params)

            elif chk in ("required_columns", "column_count_between", "column_name_pattern"):
                problem = checks.schema_problems(chk, columns, p.params)
                record(rule, None, 0.0 if problem else 100.0, not problem)
                if problem:
                    issue(rule, None, ISSUE_RULE_BREACH, problem, params=p.params)
        except ValueError as e:  # bad config surfaced at evaluation time
            issue(rule, col, ISSUE_CONFIG_ERROR, str(e), params=p.params)
        except Exception as e:  # e.g. a side query against a missing / unreadable reference table
            issue(rule, col, ISSUE_EXECUTION_ERROR, _first_line(e), params=p.params)

    return issues, list(metric_map.values()), results


def parse_overrides(raw: Optional[str]) -> Dict[str, Any]:
    if not raw:
        return {}
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("overrides must be a JSON object keyed by rule_id")
    return data
