"""Rule model, JSON loading, rule selection and column applicability. Pure Python."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from importlib import resources
from typing import Any, Dict, Iterable, List, Optional, Sequence

SEVERITIES = ["low", "medium", "high", "critical"]
SCOPES = {"column", "table"}
DATA_TYPES = {"string", "numeric", "timestamp", "date", "boolean", "binary", "complex", "other", "any"}
RULE_KEYS = {"rule_id", "name", "scope", "check", "severity", "dimension", "description", "tags",
             "applies_to", "params", "enabled"}
APPLIES_TO_KEYS = {"data_types", "column_regex", "type_regex", "requires_explicit_columns", "requires_override"}


def validate_severity(severity: str, what: str = "severity") -> str:
    """Return `severity` if it is one of SEVERITIES, else raise a ValueError naming the options."""
    if severity not in SEVERITIES:
        raise ValueError(f"{what} must be one of {SEVERITIES}, got {severity!r}")
    return severity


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

    def problems(self) -> List[str]:
        """Every problem with this rule definition (empty when valid)."""
        from .checks import KNOWN_CHECKS  # local imports avoid a cycle
        from .params import validate_params

        rid = self.rule_id
        if not rid or not isinstance(rid, str) or not re.fullmatch(r"[A-Za-z0-9_]+", rid):
            return [f"Invalid rule_id: {rid!r}"]
        out: List[str] = []
        if self.scope not in SCOPES:
            out.append(f"{rid}: scope must be one of {SCOPES}")
        if not isinstance(self.dimension, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", self.dimension or ""):
            out.append(f"{rid}: dimension must be lower_snake_case, got {self.dimension!r}")
        if self.severity not in SEVERITIES:
            out.append(f"{rid}: severity must be one of {SEVERITIES}")
        if not isinstance(self.tags, list) or not all(isinstance(t, str) for t in self.tags):
            out.append(f"{rid}: tags must be a list of strings")
        if self.check not in KNOWN_CHECKS:
            out.append(f"{rid}: unknown check {self.check!r}")
        else:
            errors, _ = validate_params(self.check, self.params, complete=False)
            out += [f"{rid}: params: {e}" for e in errors]
        out += [f"{rid}: applies_to: {e}" for e in _applies_to_problems(self.applies_to, self.scope)]
        return out

    def validate(self) -> None:
        problems = self.problems()
        if problems:
            raise ValueError("; ".join(problems))

    @classmethod
    def from_dict(cls, d: Dict[str, Any], validate: bool = True) -> "Rule":
        if not isinstance(d, dict):
            raise ValueError(f"rule must be an object, got {type(d).__name__}")
        if "rule_id" not in d or "check" not in d:
            raise ValueError(f"rule {d.get('rule_id', '?')!r}: 'rule_id' and 'check' are required")
        unknown = sorted(set(d) - RULE_KEYS)
        if unknown:
            raise ValueError(f"{d['rule_id']}: unknown key(s) {unknown}; allowed: {sorted(RULE_KEYS)}")
        r = cls(
            rule_id=d["rule_id"],
            name=d.get("name", d["rule_id"]),
            scope=d.get("scope", "column"),
            check=d["check"],
            severity=d.get("severity", "medium"),
            dimension=d.get("dimension", "validity"),
            description=d.get("description", ""),
            # copied, not coerced: list("pii") would silently become ['p', 'i', 'i']; problems() reports bad types
            tags=_copy(d.get("tags", []), list),
            applies_to=_copy(d.get("applies_to", {}), dict),
            params=_copy(d.get("params", {}), dict),
            enabled=bool(d.get("enabled", True)),
        )
        if validate:
            r.validate()
        return r


def _copy(value: Any, kind: type) -> Any:
    return kind(value) if isinstance(value, kind) else value


def _applies_to_problems(applies_to: Any, scope: str) -> List[str]:
    if not isinstance(applies_to, dict):
        return ["must be an object"]
    out = [f"unknown key {k!r}; allowed: {sorted(APPLIES_TO_KEYS)}" for k in applies_to if k not in APPLIES_TO_KEYS]
    types = applies_to.get("data_types")
    if types is not None:
        if not isinstance(types, list) or not all(isinstance(t, str) for t in types):
            out.append("'data_types' must be a list of strings")
        else:
            out += [f"unknown data type {t!r}; allowed: {sorted(DATA_TYPES)}" for t in types if t not in DATA_TYPES]
    for key in ("column_regex", "type_regex"):  # matched in Python, so they must compile
        rx = applies_to.get(key)
        if rx is None:
            continue
        try:
            re.compile(rx)
        except (re.error, TypeError) as e:
            out.append(f"{key!r} is not a valid regular expression: {e}")
    if scope == "table" and any(k in applies_to for k in ("data_types", "column_regex", "type_regex")):
        out.append("data_types / column_regex / type_regex only apply to column-scope rules")
    return out


def load_rules_json(path: Optional[str] = None) -> List[Rule]:
    """Load rules from `path`, or the bundled default_rules.json."""
    if path:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f)
    else:
        raw = json.loads(
            resources.files("lakecheck").joinpath("resources/default_rules.json").read_text("utf-8")
        )
    from .errors import ConfigError

    if not isinstance(raw, list):
        raise ConfigError(f"rules {path or 'default_rules.json'}", ["rules JSON must be a list of rule objects"])
    rules: List[Rule] = []
    problems: List[str] = []
    for i, d in enumerate(raw):  # collect every problem, not just the first
        try:
            r = Rule.from_dict(d, validate=False)
        except ValueError as e:
            problems.append(f"[{i}] {e}")
            continue
        problems += [f"[{i}] {p}" for p in r.problems()]
        rules.append(r)
    ids = [r.rule_id for r in rules]
    dupes = {i for i in ids if ids.count(i) > 1}
    if dupes:
        problems.append(f"Duplicate rule_id(s) in rules JSON: {sorted(dupes)}")
    if problems:
        raise ConfigError(f"rules {path or 'default_rules.json'}", problems)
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
    include_rules = list(include_rules or [])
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
