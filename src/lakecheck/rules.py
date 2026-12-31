"""Rule model, JSON loading, rule selection and column applicability. Pure Python."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from importlib import resources
from typing import Any, Dict, Iterable, List, Optional, Sequence

SEVERITIES = ["low", "medium", "high", "critical"]
SCOPES = {"column", "table"}


@dataclass
class Rule:
    rule_id: str
    name: str
    scope: str
    check: str
    severity: str = "medium"
    dimension: str = "validity"  # scorecard dimension: accuracy|completeness|consistency|timeliness|validity|uniqueness
    description: str = ""
    tags: List[str] = field(default_factory=list)
    applies_to: Dict[str, Any] = field(default_factory=dict)
    params: Dict[str, Any] = field(default_factory=dict)
    enabled: bool = True

    def validate(self) -> None:
        if not self.rule_id or not re.fullmatch(r"[A-Za-z0-9_]+", self.rule_id):
            raise ValueError(f"Invalid rule_id: {self.rule_id!r}")
        if self.scope not in SCOPES:
            raise ValueError(f"{self.rule_id}: scope must be one of {SCOPES}")
        if not re.fullmatch(r"[a-z][a-z0-9_]*", self.dimension or ""):
            raise ValueError(f"{self.rule_id}: dimension must be lower_snake_case, got {self.dimension!r}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"{self.rule_id}: severity must be one of {SEVERITIES}")
        from .checks import KNOWN_CHECKS  # local import to avoid a cycle

        if self.check not in KNOWN_CHECKS:
            raise ValueError(f"{self.rule_id}: unknown check {self.check!r}")

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> "Rule":
        r = cls(
            rule_id=d["rule_id"],
            name=d.get("name", d["rule_id"]),
            scope=d.get("scope", "column"),
            check=d["check"],
            severity=d.get("severity", "medium"),
            dimension=d.get("dimension", "validity"),
            description=d.get("description", ""),
            tags=list(d.get("tags", [])),
            applies_to=dict(d.get("applies_to", {})),
            params=dict(d.get("params", {})),
            enabled=bool(d.get("enabled", True)),
        )
        r.validate()
        return r


def load_rules_json(path: Optional[str] = None) -> List[Rule]:
    """Load rules from `path`, or the bundled default_rules.json."""
    if path:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
    else:
        raw = json.loads(
            resources.files("lakecheck").joinpath("resources/default_rules.json").read_text("utf-8")
        )
    rules = [Rule.from_dict(d) for d in raw]
    ids = [r.rule_id for r in rules]
    dupes = {i for i in ids if ids.count(i) > 1}
    if dupes:
        raise ValueError(f"Duplicate rule_id(s) in rules JSON: {sorted(dupes)}")
    return rules


def select_rules(
    rules: Iterable[Rule],
    include_rules: Optional[Sequence[str]] = None,
    exclude_rules: Optional[Sequence[str]] = None,
    include_tags: Optional[Sequence[str]] = None,
) -> List[Rule]:
    """Pipeline rule selection.

    - include_rules (non-empty, not ["*"]) -> exactly those ids
    - else include_tags (non-empty)       -> rules sharing any tag
    - else                                -> every enabled rule
    exclude_rules is always applied last. Disabled rules are never selected.
    """
    include_rules = [i for i in (include_rules or [])]
    exclude = set(exclude_rules or [])
    tags = set(include_tags or [])
    pool = [r for r in rules if r.enabled]

    if include_rules and include_rules != ["*"]:
        known = {r.rule_id for r in pool}
        missing = [i for i in include_rules if i not in known]
        if missing:
            raise ValueError(f"Unknown or disabled rule id(s) in pipeline config: {missing}")
        wanted = set(include_rules)
        pool = [r for r in pool if r.rule_id in wanted]
    elif tags:
        pool = [r for r in pool if tags & set(r.tags)]
    return [r for r in pool if r.rule_id not in exclude]


# ---- column applicability -------------------------------------------------------------

_NUMERIC = ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal", "byte", "short", "long")


def type_category(spark_type: str) -> str:
    t = spark_type.lower()
    if t.startswith(("array", "map", "struct")):
        return "complex"
    if t.startswith(("timestamp",)):
        return "timestamp"
    if t == "date":
        return "date"
    if t == "string" or t.startswith(("varchar", "char")):
        return "string"
    if t == "boolean":
        return "boolean"
    if t == "binary":
        return "binary"
    if t.startswith(_NUMERIC):
        return "numeric"
    return "other"


def applicable_columns(
    rule: Rule,
    columns: Sequence[Dict[str, Any]],  # [{"name":..., "type":...}, ...]
    explicit_columns: Optional[Sequence[str]] = None,
) -> List[str]:
    """Columns a column-scope rule should run on."""
    if rule.scope != "column":
        return []
    if rule.applies_to.get("requires_explicit_columns"):
        return list(explicit_columns or [])
    if explicit_columns:  # an override can always narrow/choose columns
        return list(explicit_columns)

    types = set(rule.applies_to.get("data_types", ["any"])) or {"any"}
    rx = rule.applies_to.get("column_regex")
    pattern = re.compile(rx, re.IGNORECASE) if rx else None
    trx = rule.applies_to.get("type_regex")  # matched against the raw Spark type, e.g. "^(float|double)$"
    type_pattern = re.compile(trx, re.IGNORECASE) if trx else None
    out = []
    for c in columns:
        if "any" not in types and type_category(c["type"]) not in types:
            continue
        if type_pattern and not type_pattern.search(c["type"]):
            continue
        if pattern and not pattern.search(c["name"]):
            continue
        out.append(c["name"])
    return out
