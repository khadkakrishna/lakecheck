"""Expand a table's overrides into configured rule instances. Shared by the scan engine and split().

An override for a rule is one object or a list of objects (the same rule applied several times):

    {"RULE_ID": {"columns": [...], "params": {...}, "filter": "..."}}
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union

from .params import validate_params
from .rules import Rule


@dataclass
class Instance:
    """One configured application of a rule to a table."""
    params: Dict[str, Any]                  # rule defaults merged with the override's params
    columns: Optional[List[str]] = None     # explicit columns from the override
    filter: Optional[str] = None            # row filter (row-level checks and UNIQUE_KEY only)
    errors: List[str] = field(default_factory=list)  # param problems; the instance must not run


def parse_overrides(raw: Union[None, str, Dict[str, Any]]) -> Dict[str, Any]:
    """Overrides as stored in lakecheck_pipeline_config (JSON string) or already a dict."""
    if not raw:
        return {}
    data = raw if isinstance(raw, dict) else json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("overrides must be a JSON object keyed by rule_id")
    return data


def instances(rule: Rule, overrides: Dict[str, Any]) -> List[Instance]:
    """Configured instances of `rule`. Empty when a `requires_override` rule has no override."""
    ov = overrides.get(rule.rule_id)
    raw = [{}] if ov is None else (list(ov) if isinstance(ov, list) else [ov])
    out: List[Instance] = []
    for inst in raw:
        if not isinstance(inst, dict):
            out.append(Instance(dict(rule.params), errors=["override must be an object"]))
            continue
        if rule.applies_to.get("requires_override") and not inst:
            continue  # selected but not configured for this table -> skip quietly
        params = {**rule.params, **(inst.get("params") or {})}
        errors, _ = validate_params(rule.check, params)
        out.append(Instance(params, inst.get("columns"), inst.get("filter"), errors))
    return out
