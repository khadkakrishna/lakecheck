"""Strict validation of pipeline config and overrides. Pure Python.

Why: unknown keys used to be ignored silently. A typo such as "include_rule" meant "no selection",
so a pipeline quietly ran every rule. Validation collects ALL problems and suggests fixes.
"""
from __future__ import annotations

import difflib
from typing import Any, Dict, Iterable, List, Sequence, Tuple

from . import checks
from .params import validate_params
from .rules import Rule

PIPELINE_KEYS = {"pipeline_name", "include_rules", "exclude_rules", "include_tags", "enabled", "tables"}
TABLE_KEYS = {"table", "include_rules", "exclude_rules", "include_tags", "overrides", "where_clause", "enabled"}
OVERRIDE_KEYS = {"columns", "params", "filter"}
MISPLACED_IN_PARAMS = {"columns", "filter"}  # belong at the override level, not inside params


def _hint(word: str, options: Iterable[str]) -> str:
    near = difflib.get_close_matches(str(word), list(options), n=1, cutoff=0.6)
    return f" (did you mean {near[0]!r}?)" if near else ""


def _unknown_keys(where: str, obj: Dict[str, Any], allowed: set) -> List[str]:
    return [f"{where}: unknown key {k!r}{_hint(k, allowed)}; allowed: {sorted(allowed)}"
            for k in obj if k not in allowed]


def _str_list(where: str, key: str, value: Any) -> List[str]:
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        return [f"{where}: {key!r} must be a list of strings"]
    return []


def _bool(where: str, key: str, value: Any) -> List[str]:
    return [] if value is None or isinstance(value, bool) else [f"{where}: {key!r} must be true or false"]


def validate_overrides(overrides: Any, rules: Sequence[Rule], where: str = "overrides") -> Tuple[List[str], List[str]]:
    """Returns (errors, warnings) for one table's overrides object."""
    errors: List[str] = []
    warnings: List[str] = []
    if overrides in (None, {}):
        return errors, warnings
    if not isinstance(overrides, dict):
        return [f"{where}: must be an object keyed by rule_id"], warnings
    by_id = {r.rule_id: r for r in rules}
    ids = set(by_id)
    for rule_id, ov in overrides.items():
        at = f"{where}.{rule_id}"
        if rule_id not in ids:
            errors.append(f"{where}: unknown rule_id {rule_id!r}{_hint(rule_id, ids)}")
            continue
        instances = ov if isinstance(ov, list) else [ov]
        for n, inst in enumerate(instances):
            loc = f"{at}[{n}]" if isinstance(ov, list) else at
            if not isinstance(inst, dict):
                errors.append(f"{loc}: must be an object")
                continue
            errors += _unknown_keys(loc, inst, OVERRIDE_KEYS)
            errors += _str_list(loc, "columns", inst.get("columns"))
            flt = inst.get("filter")
            if "filter" in inst and (not isinstance(flt, str) or not flt.strip()):
                errors.append(f"{loc}: 'filter' must be a non-empty SQL string")
            params = inst.get("params")
            if params is not None and not isinstance(params, dict):
                errors.append(f"{loc}: 'params' must be an object")
                continue
            misplaced = sorted(MISPLACED_IN_PARAMS & set(params or {}))
            for k in misplaced:
                errors.append(f"{loc}: {k!r} is inside 'params'; move it up one level, next to 'params'")
            if not misplaced:
                # names, types, ranges and required params, once merged with the rule's defaults
                rule = by_id[rule_id]
                pe, pw = validate_params(rule.check, {**rule.params, **(params or {})})
                errors += [f"{loc}.params: {e}" for e in pe]
                warnings += [f"{loc}.params: {w}" for w in pw]
    return errors, warnings


def validate_pipeline_config(cfg: Any, rules: Sequence[Rule]) -> Tuple[List[str], List[str]]:
    """Returns (errors, warnings) for a whole pipelines.json document."""
    errors: List[str] = []
    warnings: List[str] = []
    if not isinstance(cfg, dict) or not isinstance(cfg.get("pipelines"), list) or not cfg["pipelines"]:
        return ["config must be an object with a non-empty 'pipelines' list"], warnings
    errors += _unknown_keys("config", cfg, {"pipelines"})
    ids = {r.rule_id for r in rules}
    tags = {t for r in rules for t in r.tags}
    seen = set()

    def check_selection(where: str, obj: Dict[str, Any]) -> None:
        for key in ("include_rules", "exclude_rules"):
            errors.extend(_str_list(where, key, obj.get(key)))
            for rid in obj.get(key) or []:
                if isinstance(rid, str) and rid != "*" and rid not in ids:
                    errors.append(f"{where}: {key} has unknown rule_id {rid!r}{_hint(rid, ids)}")
        errors.extend(_str_list(where, "include_tags", obj.get("include_tags")))
        for tag in obj.get("include_tags") or []:
            if isinstance(tag, str) and tag not in tags:
                errors.append(f"{where}: include_tags has unknown tag {tag!r}{_hint(tag, tags)}")

    for i, p in enumerate(cfg["pipelines"]):
        name = p.get("pipeline_name") if isinstance(p, dict) else None
        where = f"pipelines[{i}]" + (f" ({name})" if name else "")
        if not isinstance(p, dict):
            errors.append(f"{where}: must be an object")
            continue
        if not name or not isinstance(name, str):
            errors.append(f"{where}: 'pipeline_name' is required")
        errors += _bool(where, "enabled", p.get("enabled"))
        errors += _unknown_keys(where, p, PIPELINE_KEYS)
        check_selection(where, p)
        tables = p.get("tables")
        if not isinstance(tables, list) or not tables:
            errors.append(f"{where}: 'tables' must be a non-empty list")
            continue
        for j, t in enumerate(tables):
            tw = f"{where}.tables[{j}]"
            if not isinstance(t, dict) or not t.get("table"):
                errors.append(f"{tw}: needs a 'table'")
                continue
            if not isinstance(t["table"], str):
                errors.append(f"{tw}: 'table' must be a string")
                continue
            tw += f" ({t['table']})"
            try:
                checks.quote_table(t["table"])
            except ValueError as e:
                errors.append(f"{tw}: {e}")
            if (name, t["table"]) in seen:
                errors.append(f"{tw}: duplicate (pipeline, table); the later entry would overwrite the earlier one")
            seen.add((name, t["table"]))
            errors += _unknown_keys(tw, t, TABLE_KEYS)
            errors += _bool(tw, "enabled", t.get("enabled"))
            wc = t.get("where_clause")
            if wc is not None and (not isinstance(wc, str) or not wc.strip()):
                errors.append(f"{tw}: 'where_clause' must be a non-empty SQL string")
            check_selection(tw, t)
            oe, ow = validate_overrides(t.get("overrides"), rules, f"{tw}.overrides")
            errors += oe
            warnings += ow
            # an override for a rule the table does not select has no effect
            inc = t.get("include_rules", p.get("include_rules"))
            if isinstance(inc, list) and inc and inc != ["*"] and isinstance(t.get("overrides"), dict):
                for rid in t["overrides"]:
                    if rid in ids and rid not in inc:
                        warnings.append(f"{tw}.overrides: {rid!r} is configured but not in include_rules, so it never runs")
    return errors, warnings
