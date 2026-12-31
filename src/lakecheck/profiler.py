"""Table profiler: sample a table, compute column stats, suggest rule overrides.

Modelled on Databricks Labs DQX's profiler (sample -> stats -> candidate checks -> human review).
Suggestions use the same override format as pipelines.json, and are never applied automatically.

Spark-free: the two SQL calls are injected, so the logic is unit-testable.
"""
from __future__ import annotations

import json
import math
import re
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .rules import type_category
from .sql import quote_ident

KEY_LIKE = re.compile(r"(^id$|_id$|_key$|^uuid$|_uuid$)", re.IGNORECASE)


@dataclass
class ProfileOptions:
    sample_fraction: float = 0.3      # share of rows sampled
    limit: int = 100_000              # cap on sampled rows
    seed: int = 42
    where: Optional[str] = None       # SQL filter applied before sampling (trusted config)
    min_rows: int = 100               # below this many sampled rows, no suggestions are made
    max_null_ratio: float = 0.01      # suggest NOT_NULL_COLUMNS when null ratio <= this
    null_slack_pct: float = 0.5       # allowance added on top of the observed null %
    distinct_ratio: float = 0.05      # suggest ACCEPTED_VALUES when distinct/non-null <= this
    max_in_count: int = 20            # ... and at most this many distinct values
    remove_outliers: bool = False     # clip ranges to mean +/- num_sigmas * stddev
    num_sigmas: float = 3.0
    range_margin: float = 0.10        # widen min/max by this share of (max - min) each side
    range_slack_pct: float = 0.5      # IN_RANGE / ACCEPTED_VALUES allowed fail %
    unique_ratio: float = 0.99        # key-like columns at/above this distinct ratio -> UNIQUE_KEY

    def __post_init__(self) -> None:
        """Reject impossible options up front instead of producing a silently empty or wrong profile."""
        def num(name: str, lo: float, hi: Optional[float] = None, lo_open: bool = False) -> None:
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                problems.append(f"{name} must be a number, got {v!r}")
            elif (v <= lo if lo_open else v < lo) or (hi is not None and v > hi):
                bound = f"{'>' if lo_open else '>='} {lo:g}" + (f" and <= {hi:g}" if hi is not None else "")
                problems.append(f"{name} must be {bound}, got {v!r}")

        problems: List[str] = []
        num("sample_fraction", 0, 1, lo_open=True)
        num("limit", 0, lo_open=True)
        num("min_rows", 0)
        for ratio in ("max_null_ratio", "distinct_ratio", "unique_ratio"):
            num(ratio, 0, 1)
        num("null_slack_pct", 0, 100)
        num("range_slack_pct", 0, 100)
        num("max_in_count", 1)
        num("num_sigmas", 0, lo_open=True)
        num("range_margin", 0)
        if self.where is not None and (not isinstance(self.where, str) or not self.where.strip()):
            problems.append("where must be a non-empty SQL string or None")
        if problems:
            raise ValueError("Invalid profile options: " + "; ".join(problems))


@dataclass
class ColumnStats:
    name: str
    type: str
    count: int                        # non-null values in the sample
    nulls: int
    distinct: Optional[int] = None    # approximate
    empty: Optional[int] = None       # empty / whitespace-only strings
    min: Optional[float] = None
    max: Optional[float] = None
    mean: Optional[float] = None
    stddev: Optional[float] = None

    @property
    def rows(self) -> int:
        return self.count + self.nulls

    @property
    def null_ratio(self) -> float:
        return self.nulls / self.rows if self.rows else 0.0


@dataclass
class Suggestion:
    rule_id: str
    columns: List[str]
    params: Dict[str, Any]
    reason: str


@dataclass
class ProfileResult:
    table: str
    sampled_rows: int
    options: ProfileOptions
    stats: Dict[str, ColumnStats]
    suggestions: List[Suggestion] = field(default_factory=list)

    def overrides(self) -> Dict[str, Any]:
        """Pipeline `overrides` object. A rule with several suggestions becomes a list of instances."""
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for s in self.suggestions:
            inst: Dict[str, Any] = {"columns": s.columns}
            if s.params:
                inst["params"] = s.params
            grouped.setdefault(s.rule_id, []).append(inst)
        return {rid: (v[0] if len(v) == 1 else v) for rid, v in grouped.items()}

    def to_pipeline_table(self, include_rules: Optional[Sequence[str]] = None) -> Dict[str, Any]:
        """One `tables[]` entry for pipelines.json. Suggested rules are added to include_rules if given."""
        entry: Dict[str, Any] = {"table": self.table, "overrides": self.overrides()}
        if include_rules is not None:
            entry["include_rules"] = list(dict.fromkeys([*include_rules, *self.overrides()]))
        if self.options.where:
            entry["where_clause"] = self.options.where
        return entry

    def explain(self) -> str:
        lines = [f"Profile of {self.table}: {self.sampled_rows} sampled rows, {len(self.stats)} columns, "
                 f"{len(self.suggestions)} suggestions"]
        lines += [f"  {s.rule_id:<18} {','.join(s.columns):<28} {s.reason}" for s in self.suggestions]
        return "\n".join(lines)

    def save(self, path: str) -> None:
        """Write a reviewable JSON file: suggestions, overrides and per-column stats."""
        doc = {"table": self.table, "sampled_rows": self.sampled_rows,
               "options": asdict(self.options), "overrides": self.overrides(),
               "suggestions": [asdict(s) for s in self.suggestions],
               "stats": {k: asdict(v) for k, v in self.stats.items()}}
        with open(path, "w", encoding="utf-8") as f:
            json.dump(doc, f, indent=2, default=str)


AggFn = Callable[[Dict[str, str]], Dict[str, Any]]   # alias -> SQL aggregate  =>  alias -> value
ValuesFn = Callable[[str, int], List[Any]]           # column, n -> up to n distinct non-null values (n+1 asked)


def build_stats_exprs(columns: Sequence[Dict[str, str]]) -> Dict[str, str]:
    exprs = {"rows": "count(*)"}
    for i, c in enumerate(columns):
        q, cat = quote_ident(c["name"]), type_category(c["type"])
        exprs[f"c{i}_n"] = f"count({q})"
        if cat in ("string", "numeric", "date", "timestamp", "boolean"):
            # exact for key-like names (uniqueness is judged on it), approximate otherwise
            exprs[f"c{i}_d"] = (f"count(DISTINCT {q})" if KEY_LIKE.search(c["name"])
                                else f"approx_count_distinct({q})")
        if cat == "string":
            exprs[f"c{i}_e"] = f"count_if(trim({q}) = '')"
        elif cat == "numeric":
            d = f"cast({q} AS double)"
            exprs[f"c{i}_min"], exprs[f"c{i}_max"] = f"min({d})", f"max({d})"
            exprs[f"c{i}_avg"], exprs[f"c{i}_sd"] = f"avg({d})", f"stddev_pop({d})"
    return exprs


def collect_stats(columns: Sequence[Dict[str, str]], run_agg: AggFn) -> Tuple[int, Dict[str, ColumnStats]]:
    v = run_agg(build_stats_exprs(columns))
    rows = int(v.get("rows") or 0)
    out: Dict[str, ColumnStats] = {}
    f = lambda x: None if x is None else float(x)
    for i, c in enumerate(columns):
        n = int(v.get(f"c{i}_n") or 0)
        out[c["name"]] = ColumnStats(
            c["name"], c["type"], n, rows - n,
            None if v.get(f"c{i}_d") is None else int(v[f"c{i}_d"]),
            None if v.get(f"c{i}_e") is None else int(v[f"c{i}_e"]),
            f(v.get(f"c{i}_min")), f(v.get(f"c{i}_max")), f(v.get(f"c{i}_avg")), f(v.get(f"c{i}_sd")))
    return rows, out


def _round_sig(x: float, sig: int = 4) -> float:
    if x == 0 or not math.isfinite(x):
        return x
    return round(x, sig - 1 - int(math.floor(math.log10(abs(x)))))


def _fmt_num(x: float) -> Any:
    return int(x) if float(x).is_integer() else x


def suggest(rows: int, stats: Dict[str, ColumnStats], opt: ProfileOptions,
            get_values: Optional[ValuesFn] = None) -> List[Suggestion]:
    """Turn column stats into candidate rule overrides. Pure function."""
    if rows < opt.min_rows:
        return []
    out: List[Suggestion] = []

    # NOT_NULL_COLUMNS: grouped by allowance so the output stays short
    by_allow: Dict[float, List[str]] = {}
    for s in stats.values():
        if s.count and s.null_ratio <= opt.max_null_ratio:
            allow = round(s.null_ratio * 100 + opt.null_slack_pct, 2)
            by_allow.setdefault(allow, []).append(s.name)
    for allow, cols in sorted(by_allow.items()):
        out.append(Suggestion("NOT_NULL_COLUMNS", cols, {"max_fail_pct": allow},
                              f"null ratio <= {opt.max_null_ratio:.1%} in sample (allowance {allow}%)"))

    for s in stats.values():
        cat = type_category(s.type)
        key_like = bool(KEY_LIKE.search(s.name))

        # UNIQUE_KEY: key-named columns that look unique
        if key_like and s.count and s.distinct and s.distinct / s.count >= opt.unique_ratio:
            out.append(Suggestion("UNIQUE_KEY", [s.name], {},
                                  f"{s.distinct} distinct of {s.count} values (approximate) and key-like name"))
            continue
        if key_like:
            continue

        # ACCEPTED_VALUES: small closed sets
        if (cat in ("string", "numeric") and s.count and s.distinct is not None and get_values
                and s.distinct <= opt.max_in_count and s.distinct / s.count <= opt.distinct_ratio
                and not (cat == "numeric" and s.max is not None and s.min is not None and s.max != int(s.max))):
            vals = [v for v in get_values(s.name, opt.max_in_count) if v is not None]
            if 0 < len(vals) <= opt.max_in_count:
                out.append(Suggestion("ACCEPTED_VALUES", [s.name],
                                      {"values": sorted(str(v) for v in vals), "max_fail_pct": opt.range_slack_pct},
                                      f"{len(vals)} distinct values across {s.count} rows"))
                continue

        # IN_RANGE: numeric columns with real spread
        if cat == "numeric" and s.count and s.min is not None and s.max is not None and s.min != s.max:
            lo, hi = s.min, s.max
            if opt.remove_outliers and s.stddev and s.mean is not None:
                lo, hi = max(lo, s.mean - opt.num_sigmas * s.stddev), min(hi, s.mean + opt.num_sigmas * s.stddev)
            span = hi - lo
            lo, hi = _round_sig(lo - opt.range_margin * span), _round_sig(hi + opt.range_margin * span)
            if s.min >= 0 and lo < 0:
                lo = 0  # don't invent negative room for a non-negative column
            out.append(Suggestion("IN_RANGE", [s.name],
                                  {"min": _fmt_num(lo), "max": _fmt_num(hi), "max_fail_pct": opt.range_slack_pct},
                                  f"observed {s.min:g}..{s.max:g}, widened {opt.range_margin:.0%}"
                                  + (", outliers clipped" if opt.remove_outliers else "")))
    return out


def profile(table: str, columns: Sequence[Dict[str, str]], run_agg: AggFn, get_values: ValuesFn,
            options: Optional[ProfileOptions] = None) -> ProfileResult:
    opt = options or ProfileOptions()
    rows, stats = collect_stats(columns, run_agg)
    return ProfileResult(table, rows, opt, stats, suggest(rows, stats, opt, get_values))
