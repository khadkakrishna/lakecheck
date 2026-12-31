"""Per-table evaluation engine. Spark-free: SQL executors are injected.

evaluate_table() works in three steps:

  1. plan      expand rules x override instances x columns into probes (sharing one scan) and side queries
  2. execute   run the scan, isolating any probe whose SQL fails, and record base metrics
  3. evaluate  turn each observed value into a CheckResult and, when it fails, an Issue

Problems with one rule are reported against that rule (CONFIG_ERROR / EXECUTION_ERROR) and never stop
the table's other checks.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from . import anomaly, checks
from .models import (
    ISSUE_ANOMALY,
    ISSUE_CONFIG_ERROR,
    ISSUE_EXECUTION_ERROR,
    ISSUE_RULE_BREACH,
    CheckResult,
    History,
    Issue,
    Metric,
    RunContext,
)
from .overrides import Instance, instances, parse_overrides
from .rules import Rule, applicable_columns

# Re-exported: these names lived here before models.py / overrides.py existed.
__all__ = ["evaluate_table", "parse_overrides", "Issue", "CheckResult", "Metric", "History", "RunContext",
           "ISSUE_RULE_BREACH", "ISSUE_ANOMALY", "ISSUE_CONFIG_ERROR", "ISSUE_EXECUTION_ERROR"]

QueryFn = Callable[[Dict[str, str]], Dict[str, Any]]  # alias -> SQL expr  =>  alias -> value
SqlFn = Callable[[str], Any]  # full SQL => first value of first row

SCHEMA_CHECKS = ("required_columns", "column_count_between", "column_name_pattern")


@dataclass
class _Plan:
    rule: Rule
    column: Optional[str]
    params: Dict[str, Any]
    alias: Optional[str] = None  # set for probes (single scan)
    side_sql: Optional[str] = None  # set for side queries
    denom_alias: Optional[str] = None  # filtered row count when the rule has a `filter`


def _validate_param_columns(params: Dict[str, Any], col_names: Sequence[str], table: str) -> None:
    """Columns named inside params must exist, or the whole scan would fail on one bad rule."""
    named = [params.get("base_column"), params.get("column")] + list(params.get("group_by") or [])
    for c in named:
        if c and c != "*" and c not in col_names:
            raise ValueError(f"Column {c!r} not found in {table}")


def _first_line(e: BaseException, n: int = 300) -> str:
    return f"{type(e).__name__}: {(str(e).strip().splitlines() or [''])[0][:n]}"


@dataclass
class _TableEvaluation:
    ctx: RunContext
    table: str
    columns: Sequence[Dict[str, str]]
    history: History
    run_query: QueryFn
    run_sql: Optional[SqlFn]
    where: str
    issues: List[Issue] = field(default_factory=list)
    results: List[CheckResult] = field(default_factory=list)
    metrics: Dict[Tuple[str, str], Metric] = field(default_factory=dict)  # (column, metric) -> latest
    plans: List[_Plan] = field(default_factory=list)
    exprs: Dict[str, str] = field(default_factory=dict)  # alias -> SQL aggregate in the single scan
    _probe_alias: Dict[str, str] = field(default_factory=dict)  # SQL expr -> alias (dedupes probes)
    bad_probes: Dict[str, str] = field(default_factory=dict)  # alias -> SQL error
    values: Dict[str, Any] = field(default_factory=dict)
    total: int = 0
    null_pct: Dict[str, float] = field(default_factory=dict)
    signature: str = ""

    def __post_init__(self) -> None:
        self.col_names = [c["name"] for c in self.columns]
        self.qtable = checks.quote_table(self.table)
        self.exprs["row_count"] = "count(*)"
        self.null_alias = {}
        for i, c in enumerate(self.columns):
            self.null_alias[c["name"]] = f"nulls_{i}"
            self.exprs[f"nulls_{i}"] = f"count_if({checks.quote_ident(c['name'])} IS NULL)"

    # ---- recording ----------------------------------------------------------------------------
    def issue(self, rule: Rule, column: Optional[str], itype: str, message: str, *, observed=None,
              expected=None, failed=None, total=None, params: Optional[Dict[str, Any]] = None) -> None:
        name = (params or {}).get("name") or rule.name
        self.issues.append(Issue(self.ctx.run_id, self.ctx.run_ts, self.ctx.pipeline_name, self.table, column,
                                 rule.rule_id, name, rule.check, itype, rule.severity, observed, expected,
                                 failed, total, message, rule.dimension))

    def record(self, rule: Rule, column: Optional[str], score: float, passed: bool) -> None:
        self.results.append(CheckResult(self.ctx.run_id, self.ctx.run_ts, self.ctx.pipeline_name, self.table,
                                        column, rule.rule_id, rule.dimension,
                                        round(max(0.0, min(100.0, score)), 4), passed))

    def binary(self, p: _Plan, bad: bool, message: str, itype: str = ISSUE_RULE_BREACH, **kw: Any) -> None:
        """Pass/fail check: score 100 or 0, and an Issue when it fails."""
        self.record(p.rule, p.column, 0.0 if bad else 100.0, not bad)
        if bad:
            self.issue(p.rule, p.column, itype, message, params=p.params, **kw)

    def metric(self, column: str, name: str, value: Optional[float], value_str: Optional[str] = None) -> None:
        self.metrics[(column, name)] = Metric(self.ctx.run_id, self.ctx.run_ts, self.table, column, name,
                                              value, value_str)

    # ---- 1. plan --------------------------------------------------------------------------------
    def _alias_for(self, expr: str) -> str:
        alias = self._probe_alias.setdefault(expr, f"p{len(self._probe_alias)}")
        self.exprs[alias] = expr
        return alias

    def plan(self, rules: Sequence[Rule], overrides: Dict[str, Any]) -> None:
        for rule in rules:
            for inst in instances(rule, overrides):
                if rule.scope == "table":
                    if inst.columns:
                        inst.params["columns"] = inst.columns
                    targets: List[Optional[str]] = [None]
                else:
                    targets = list(applicable_columns(rule, self.columns, inst.columns))
                    if rule.applies_to.get("requires_explicit_columns") and not targets:
                        continue
                for col in targets:
                    try:
                        self._plan_target(rule, inst, col)
                    except ValueError as e:
                        self.issue(rule, col, ISSUE_CONFIG_ERROR, str(e), params=inst.params)

    def _plan_target(self, rule: Rule, inst: Instance, col: Optional[str]) -> None:
        params, flt, chk = inst.params, inst.filter, rule.check
        if inst.errors:
            raise ValueError("invalid params: " + "; ".join(inst.errors))
        if col is not None and col not in self.col_names:
            raise ValueError(f"Column {col!r} not found in {self.table}")
        _validate_param_columns(params, self.col_names, self.table)
        if checks.is_column_probe(chk):
            expr = checks.build_column_probe(chk, col, params, flt)  # type: ignore[arg-type]
        elif chk in checks.TABLE_PROBES:
            expr = checks.build_table_probe(chk, params, self.col_names, flt)
        elif flt:
            raise ValueError(f"filter is not supported for check {chk!r}")
        elif chk in checks.SIDE_CHECKS:
            if self.run_sql is None:
                raise ValueError("this runner does not support side-query checks")
            # total is unknown until the scan runs; the SQL does not depend on it
            sql = checks.build_side_query(chk, self.qtable, self.where, col, params, 0)
            self.plans.append(_Plan(rule, col, params, side_sql=sql))
            return
        else:
            self.plans.append(_Plan(rule, col, params))  # derived: needs no SQL of its own
            return
        denom = self._alias_for(f"count_if({flt})") if flt else None
        self.plans.append(_Plan(rule, col, params, alias=self._alias_for(expr), denom_alias=denom))

    # ---- 2. execute -----------------------------------------------------------------------------
    def execute(self) -> None:
        try:
            self.values = self.run_query(self.exprs)
        except Exception:
            # One invalid expression must not fail the whole table: rerun base metrics, then each probe alone.
            base = {k: v for k, v in self.exprs.items() if k == "row_count" or k.startswith("nulls_")}
            self.values = dict(self.run_query(base))  # if even this fails, the table is the problem -> propagate
            for alias, expr in self.exprs.items():
                if alias in base:
                    continue
                try:
                    self.values.update(self.run_query({alias: expr}))
                except Exception as e:
                    self.bad_probes[alias] = _first_line(e)
        self.total = int(self.values.get("row_count") or 0)
        self.metric("", "row_count", float(self.total))
        for c in self.columns:
            n = int(self.values.get(self.null_alias[c["name"]]) or 0)
            self.null_pct[c["name"]] = (n / self.total * 100.0) if self.total else 0.0
            self.metric(c["name"], "null_pct", self.null_pct[c["name"]])
        self.signature = checks.schema_signature(list(self.columns))
        self.metric("", "schema_signature", None, self.signature)

    # ---- 3. evaluate ----------------------------------------------------------------------------
    def evaluate(self) -> None:
        for p in self.plans:
            failed_alias = next((a for a in (p.alias, p.denom_alias) if a in self.bad_probes), None)
            if failed_alias:
                self.issue(p.rule, p.column, ISSUE_CONFIG_ERROR, f"SQL error: {self.bad_probes[failed_alias]}",
                           params=p.params)
                continue
            try:
                if p.alias is not None or p.side_sql is not None:
                    self._evaluate_observed(p)
                else:
                    handler = _DERIVED.get(p.rule.check)
                    if handler is not None:
                        handler(self, p)
            except ValueError as e:  # bad config surfaced at evaluation time
                self.issue(p.rule, p.column, ISSUE_CONFIG_ERROR, str(e), params=p.params)
            except Exception as e:  # e.g. a side query against a missing / unreadable reference table
                self.issue(p.rule, p.column, ISSUE_EXECUTION_ERROR, _first_line(e), params=p.params)

    def _evaluate_observed(self, p: _Plan) -> None:
        chk, col = p.rule.check, p.column
        if p.side_sql is not None:
            raw = self.run_sql(p.side_sql)  # type: ignore[misc]  # side plans exist only when run_sql is set
        else:
            raw = self.values.get(p.alias or "")
        observed = None if raw is None else float(raw)
        mname = (checks.ANOMALY_PROBES.get(chk) or (p.params.get("agg") if chk == "aggregate_between" else None)
                 or p.params.get("name") or chk)
        self.metric(col or "", mname, observed)

        if chk in checks.ANOMALY_PROBES:
            self._check_anomaly(p, (col or "", mname), observed, f"{mname} of {col}")
            return
        den = int(self.values.get(p.denom_alias) or 0) if p.denom_alias else self.total
        breached, expected, msg = checks.evaluate_probe(chk, observed, den, p.params)
        if chk in checks.COUNT_CHECKS:
            if den:
                self.record(p.rule, col, 100.0 - (observed or 0.0) / den * 100.0, not breached)
        else:
            self.record(p.rule, col, 0.0 if breached else 100.0, not breached)
        if breached:
            failed = int(observed) if chk in checks.COUNT_CHECKS and observed is not None else None
            self.issue(p.rule, col, ISSUE_RULE_BREACH, msg, observed=observed, expected=expected,
                       failed=failed, total=den, params=p.params)

    def _check_anomaly(self, p: _Plan, key: Tuple[str, str], value: Optional[float], label: str) -> None:
        """Records a pass/fail result only once enough history exists to judge."""
        prm = p.params
        window = int(prm.get("lookback_days", 30))
        min_history = int(prm.get("min_history", 7))
        z_threshold = prm.get("z_threshold", 3.0)
        res = anomaly.detect(
            value, self.history.numeric.get(key, [])[-window:],
            z_threshold=float(z_threshold), min_history=min_history,
            min_abs_diff=float(prm.get("min_abs_diff", 0.0)),
            min_rel_diff=float(prm.get("min_rel_diff", 0.0)),
            direction=prm.get("direction", "both"),
        )
        if value is not None and res.n_history >= max(min_history, 2):
            self.record(p.rule, p.column, 0.0 if res.is_anomaly else 100.0, not res.is_anomaly)
        if res.is_anomaly:
            z = "inf" if res.z in (float("inf"), float("-inf")) else f"{res.z:.1f}"
            self.issue(p.rule, p.column, ISSUE_ANOMALY,
                       f"{label} = {value:.4g}; history mean {res.mean:.4g} ± {res.std:.4g} (z={z}, n={res.n_history})",
                       observed=value, expected=f"mean {res.mean:.4g}, |z| <= {z_threshold}",
                       total=self.total, params=p.params)

    # ---- derived checks: computed from base metrics, schema or history ---------------------------
    def _row_count_min(self, p: _Plan) -> None:
        lo = int(p.params.get("min_rows", 1))
        self.binary(p, self.total < lo, f"row count {self.total} < minimum {lo}",
                    observed=float(self.total), expected=f"row_count >= {lo}", total=self.total)

    def _row_count_max(self, p: _Plan) -> None:
        hi = int(p.params.get("max_rows", 0))
        self.binary(p, self.total > hi, f"row count {self.total} > maximum {hi}",
                    observed=float(self.total), expected=f"row_count <= {hi}", total=self.total)

    def _row_count_anomaly(self, p: _Plan) -> None:
        self._check_anomaly(p, ("", "row_count"), float(self.total), "row count")

    def _null_pct_anomaly(self, p: _Plan) -> None:
        self._check_anomaly(p, (p.column, "null_pct"), self.null_pct[p.column], f"null % of {p.column}")  # type: ignore[arg-type,index]

    def _row_count_change(self, p: _Plan) -> None:  # day-over-day, works from the second run
        prev = self.history.numeric.get(("", "row_count"), [])
        if not prev or prev[-1] <= 0:
            return
        change = (self.total - prev[-1]) / prev[-1] * 100.0
        drop, rise = float(p.params.get("max_drop_pct", 50)), p.params.get("max_increase_pct")
        bad = change < -drop or (rise is not None and change > float(rise))
        self.binary(p, bad, f"row count {self.total} vs previous run {int(prev[-1])} ({change:+.1f}%)", ISSUE_ANOMALY,
                    observed=change, expected=f"-{drop}% <= change <= {rise if rise is not None else 'inf'}%",
                    total=self.total)

    def _schema_drift(self, p: _Plan) -> None:
        if self.history.schema_signature is None:
            return  # first run: nothing to compare with
        diff = checks.schema_diff(self.history.schema_signature, self.signature)
        self.binary(p, bool(diff), f"schema changed: {diff}", ISSUE_ANOMALY, expected="schema unchanged")

    def _schema_check(self, p: _Plan) -> None:
        problem = checks.schema_problems(p.rule.check, self.columns, p.params)
        self.binary(p, bool(problem), problem or "")


_DERIVED: Dict[str, Callable[[_TableEvaluation, _Plan], None]] = {
    "row_count_min": _TableEvaluation._row_count_min,
    "row_count_max": _TableEvaluation._row_count_max,
    "row_count_anomaly": _TableEvaluation._row_count_anomaly,
    "null_pct_anomaly": _TableEvaluation._null_pct_anomaly,
    "row_count_change": _TableEvaluation._row_count_change,
    "schema_drift": _TableEvaluation._schema_drift,
    **dict.fromkeys(SCHEMA_CHECKS, _TableEvaluation._schema_check),
}
assert set(_DERIVED) == checks.DERIVED, "every derived check needs a handler"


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
    """Evaluate `rules` on one table. Returns (issues, metrics, check_results)."""
    ev = _TableEvaluation(ctx, table, columns, history, run_query, run_sql, where)
    ev.plan(rules, overrides)
    ev.execute()
    ev.evaluate()
    return ev.issues, list(ev.metrics.values()), ev.results
