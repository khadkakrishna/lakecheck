"""Weighted data quality scorecard. Pure Python (no Spark).

    Dimension     Metric                        Weight  Target  Current  Score
    Accuracy      % matching reference source   25%     >95%    92.0%    23.0
    ...
    OVERALL                                     100%                     93.1

Current  = mean quality score (0-100) of every check evaluated in that dimension.
Score    = weight x current / 100, rounded half-up to 1 decimal.
OVERALL  = sum of the displayed dimension scores. Dimensions with no checks are shown as n/a
           and left out; the overall is then rescaled over the dimensions that were scored.
"""
from __future__ import annotations

import html
import json
import operator
import re
from dataclasses import asdict, dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from importlib import resources
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

_OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}


@dataclass(frozen=True)
class DimensionSpec:
    dimension: str
    metric: str
    weight: float
    target: str  # e.g. ">95"; the percent sign is optional

    @property
    def label(self) -> str:
        return self.dimension.replace("_", " ").title()

    def parse_target(self) -> Tuple[str, float]:
        m = re.fullmatch(r"\s*(>=|<=|>|<)\s*([0-9]+(?:\.[0-9]+)?)\s*%?\s*", self.target)
        if not m:
            raise ValueError(f"{self.dimension}: target must look like '>95' or '>=99.5', got {self.target!r}")
        return m.group(1), float(m.group(2))


def load_scorecard_config(path: Optional[str] = None) -> List[DimensionSpec]:
    """Dimensions, weights and targets from `path`, or the bundled scorecard.json."""
    if path:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
    else:
        raw = json.loads(resources.files("lakecheck").joinpath("resources/scorecard.json").read_text("utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("dimensions"), list) or not raw["dimensions"]:
        raise ValueError("Scorecard config must be an object with a non-empty 'dimensions' list")
    specs = []
    for i, d in enumerate(raw["dimensions"]):
        missing = [k for k in ("dimension", "weight", "target") if not isinstance(d, dict) or k not in d]
        if missing:
            raise ValueError(f"Scorecard config dimensions[{i}]: missing {missing}")
        unknown = sorted(set(d) - {"dimension", "metric", "weight", "target"})
        if unknown:
            raise ValueError(f"Scorecard config dimensions[{i}] ({d['dimension']}): unknown key(s) {unknown}")
        if isinstance(d["weight"], bool) or not isinstance(d["weight"], (int, float)):
            raise ValueError(f"Scorecard config {d['dimension']}: weight must be a number, got {d['weight']!r}")
        specs.append(DimensionSpec(d["dimension"], d.get("metric", ""), float(d["weight"]), str(d["target"])))
    names = [s.dimension for s in specs]
    if len(set(names)) != len(names):
        raise ValueError("Duplicate dimension in scorecard config")
    if any(s.weight <= 0 for s in specs):
        raise ValueError("Scorecard weights must be > 0")
    for s in specs:
        s.parse_target()
    return specs


def _round1(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)


def _dec(x: float) -> Decimal:
    return Decimal(str(round(x, 6)))


def _fmt_pct(x: float) -> str:
    return f"{x:g}%"


@dataclass
class ScoreRow:
    dimension: str
    metric: str
    weight: float
    target: str
    current: Optional[float]  # percent, None when no checks ran in this dimension
    score: Optional[float]
    target_met: Optional[bool]
    checks: int

    @property
    def target_label(self) -> str:
        op, val = DimensionSpec(self.dimension, "", 1, self.target).parse_target()
        return f"{op}{val:g}%"


@dataclass
class Scorecard:
    rows: List[ScoreRow]
    overall: Optional[float]
    weight_total: float
    not_scored: List[str] = field(default_factory=list)  # configured dimensions with no checks
    ignored_dimensions: List[str] = field(default_factory=list)  # rule dimensions missing from config

    def to_records(self) -> List[Dict[str, Any]]:
        out = [asdict(r) for r in self.rows]
        out.append({"dimension": "OVERALL", "metric": "", "weight": self.weight_total, "target": "",
                    "current": None, "score": self.overall, "target_met": None,
                    "checks": sum(r.checks for r in self.rows)})
        return out

    # -- rendering ------------------------------------------------------------------------
    def _table(self) -> List[List[str]]:
        head = ["Dimension", "Metric", "Weight", "Target", "Current", "Score"]
        body = []
        for r in self.rows:
            body.append([r.dimension.replace("_", " ").title(), r.metric, _fmt_pct(r.weight), r.target_label,
                         "n/a" if r.current is None else f"{r.current:.1f}%",
                         "n/a" if r.score is None else f"{r.score:.1f}"])
        body.append(["OVERALL", "", _fmt_pct(self.weight_total), "", "",
                     "n/a" if self.overall is None else f"{self.overall:.1f}"])
        return [head] + body

    def _notes(self) -> List[str]:
        notes = []
        if self.not_scored:
            notes.append("No checks ran for: " + ", ".join(self.not_scored) +
                         ". They are excluded and the overall is rescaled over the scored dimensions.")
        if self.ignored_dimensions:
            notes.append("Rules tagged with dimensions missing from the scorecard config were ignored: " +
                         ", ".join(self.ignored_dimensions))
        return notes

    def to_markdown(self) -> str:
        t = self._table()
        lines = ["| " + " | ".join(t[0]) + " |", "|---|---|--:|--:|--:|--:|"]
        for row in t[1:]:
            cells = [f"**{c}**" if row[0] == "OVERALL" and c else c for c in row]
            lines.append("| " + " | ".join(cells) + " |")
        return "\n".join(lines + [""] + [f"_{n}_" for n in self._notes()]).rstrip() + "\n"

    def to_text(self) -> str:
        t = self._table()
        widths = [max(len(r[i]) for r in t) for i in range(6)]
        fmt = lambda r: "  ".join(c.ljust(widths[i]) if i < 2 else c.rjust(widths[i]) for i, c in enumerate(r))
        lines = [fmt(t[0]), "  ".join("-" * w for w in widths)] + [fmt(r) for r in t[1:-1]]
        lines += ["  ".join("-" * w for w in widths), fmt(t[-1])]
        return "\n".join(lines + [""] + self._notes()).rstrip() + "\n"

    def to_html(self) -> str:
        """HTML table for Databricks `displayHTML(...)`. Status uses text plus colour."""
        cell = "padding:6px 12px;border-bottom:1px solid #ddd;"
        head = "".join(f'<th style="{cell}text-align:{"left" if i < 2 else "right"}">{h}</th>'
                       for i, h in enumerate(self._table()[0]))
        body = []
        for r in self.rows:
            if r.current is None:
                status, color = "", "inherit"
            else:
                status, color = ("&#10003;", "#1a7f37") if r.target_met else ("&#10007;", "#b42318")
            cur = "n/a" if r.current is None else f"{r.current:.1f}% {status}"
            sc = "n/a" if r.score is None else f"{r.score:.1f}"
            body.append(
                f'<tr><td style="{cell}">{html.escape(r.dimension.replace("_", " ").title())}</td>'
                f'<td style="{cell}">{html.escape(r.metric)}</td>'
                f'<td style="{cell}text-align:right">{_fmt_pct(r.weight)}</td>'
                f'<td style="{cell}text-align:right">{html.escape(r.target_label)}</td>'
                f'<td style="{cell}text-align:right;color:{color}">{cur}</td>'
                f'<td style="{cell}text-align:right">{sc}</td></tr>')
        ov = "n/a" if self.overall is None else f"{self.overall:.1f}"
        body.append(f'<tr style="font-weight:bold"><td style="{cell}">OVERALL</td><td style="{cell}"></td>'
                    f'<td style="{cell}text-align:right">{_fmt_pct(self.weight_total)}</td>'
                    f'<td style="{cell}"></td><td style="{cell}"></td><td style="{cell}text-align:right">{ov}</td></tr>')
        notes = "".join(f"<p><i>{html.escape(n)}</i></p>" for n in self._notes())
        return f'<table style="border-collapse:collapse;font-family:sans-serif">{ "<tr>" + head + "</tr>" }{"".join(body)}</table>{notes}'

    def __str__(self) -> str:
        return self.to_text()


def aggregate(results: Iterable[Any]) -> Dict[str, Tuple[float, int]]:
    """CheckResult-like objects (.dimension, .score) -> {dimension: (mean_score, n)}."""
    acc: Dict[str, List[float]] = {}
    for r in results:
        acc.setdefault(r.dimension, []).append(float(r.score))
    return {d: (sum(v) / len(v), len(v)) for d, v in acc.items()}


def build_scorecard(aggregates: Mapping[str, Tuple[float, int]],
                    specs: Optional[Sequence[DimensionSpec]] = None) -> Scorecard:
    """Build the scorecard from {dimension: (mean_score_pct, n_checks)}."""
    specs = list(specs) if specs is not None else load_scorecard_config()
    rows: List[ScoreRow] = []
    scored_weight = Decimal(0)
    total_weight = sum(Decimal(str(s.weight)) for s in specs)
    score_sum = Decimal(0)
    not_scored: List[str] = []

    for s in specs:
        op, tgt = s.parse_target()
        agg = aggregates.get(s.dimension)
        if not agg or not agg[1]:
            rows.append(ScoreRow(s.dimension, s.metric, s.weight, s.target, None, None, None, 0))
            not_scored.append(s.dimension)
            continue
        current = max(0.0, min(100.0, agg[0]))
        score = _round1(Decimal(str(s.weight)) * _dec(current) / 100)
        rows.append(ScoreRow(s.dimension, s.metric, s.weight, s.target, round(current, 2), float(score),
                             _OPS[op](round(current, 2), tgt), int(agg[1])))
        score_sum += score
        scored_weight += Decimal(str(s.weight))

    overall: Optional[float] = None
    if scored_weight:
        overall = float(_round1(score_sum * total_weight / scored_weight))
    ignored = sorted(set(aggregates) - {s.dimension for s in specs})
    return Scorecard(rows, overall, float(total_weight), not_scored, ignored)
