"""Command line: validate config and list rules without Spark.

    lakecheck validate pipelines.json [more.json ...] [--rules my_rules.json] [--strict]
    lakecheck rules [--rules my_rules.json] [--tag completeness] [--check not_null] [--json]
    lakecheck checks [CHECK ...]          # parameters each check accepts

`validate` runs the same checks as LakeCheck.sync_pipelines(), so a CI job on the config repository
catches typos before anything reaches lakecheck_pipeline_config. Exit code 1 means errors were found
(or warnings, with --strict).
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import Optional, Sequence

from . import __version__
from .config_validation import validate_pipeline_config
from .errors import ConfigError
from .params import ONE_OF, SPECS
from .rules import Rule, load_rules_json


def _cmd_validate(args: argparse.Namespace) -> int:
    try:
        rules = load_rules_json(args.rules)
    except (ConfigError, OSError, json.JSONDecodeError) as e:
        print(f"rules: {e}", file=sys.stderr)
        return 1
    print(f"rules: {len(rules)} OK ({args.rules or 'bundled default_rules.json'})")
    failed = False
    for path in args.pipelines:
        try:
            with open(path, encoding="utf-8") as f:
                cfg = json.load(f)
        except (OSError, json.JSONDecodeError) as e:
            print(f"{path}: cannot read JSON: {e}", file=sys.stderr)
            failed = True
            continue
        errors, warnings = validate_pipeline_config(cfg, rules)
        for w in warnings:
            print(f"{path}: warning: {w}", file=sys.stderr)
        for err in errors:
            print(f"{path}: error: {err}", file=sys.stderr)
        if errors or (args.strict and warnings):
            failed = True
        else:
            n = sum(len(p.get("tables") or []) for p in cfg["pipelines"])
            print(f"{path}: OK ({len(cfg['pipelines'])} pipeline(s), {n} table(s), {len(warnings)} warning(s))")
    return 1 if failed else 0


def _cmd_rules(args: argparse.Namespace) -> int:
    try:
        rules = load_rules_json(args.rules)
    except (ConfigError, OSError, json.JSONDecodeError) as e:
        print(f"rules: {e}", file=sys.stderr)
        return 1
    if args.tag:
        rules = [r for r in rules if args.tag in r.tags]
    if args.check:
        rules = [r for r in rules if r.check == args.check]
    if args.json:
        print(json.dumps([{"rule_id": r.rule_id, "name": r.name, "check": r.check, "scope": r.scope,
                           "severity": r.severity, "dimension": r.dimension, "tags": r.tags,
                           "auto": _is_auto(r), "enabled": r.enabled} for r in rules], indent=2))
        return 0
    w = max([len(r.rule_id) for r in rules] + [7])
    print(f"{'RULE_ID':<{w}}  {'CHECK':<22} {'SEVERITY':<8}  {'DIMENSION':<12} AUTO  NAME")
    for r in rules:
        print(f"{r.rule_id:<{w}}  {r.check:<22} {r.severity:<8}  {r.dimension:<12} "
              f"{'yes ' if _is_auto(r) else 'no  '}  {r.name}{'' if r.enabled else '  (disabled)'}")
    print(f"\n{len(rules)} rule(s); AUTO = runs without an override")
    return 0


def _is_auto(r: Rule) -> bool:
    return not (r.applies_to.get("requires_override") or r.applies_to.get("requires_explicit_columns"))


def _cmd_checks(args: argparse.Namespace) -> int:
    names = args.names or sorted(SPECS)
    unknown = [n for n in names if n not in SPECS]
    if unknown:
        print(f"unknown check(s): {unknown}", file=sys.stderr)
        return 1
    for name in names:
        spec = SPECS[name]
        print(name)
        if not spec:
            print("    (no params)")
        for key, p in sorted(spec.items()):
            bits = [p.kind]
            if p.required:
                bits.append("required")
            if p.choices:
                bits.append("one of " + "|".join(p.choices))
            if p.min is not None or p.max is not None:
                bits.append(f"range [{'' if p.min is None else f'{p.min:g}'}, {'' if p.max is None else f'{p.max:g}'}]")
            print(f"    {key:<18} {', '.join(bits)}")
        if name in ONE_OF:
            print(f"    (at least one of {', '.join(ONE_OF[name])})")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="lakecheck", description="lakecheck config tools (no Spark needed)")
    ap.add_argument("--version", action="version", version=f"lakecheck {__version__}")
    sub = ap.add_subparsers(dest="cmd", required=True)

    v = sub.add_parser("validate", help="validate pipelines JSON (and a custom rules JSON)")
    v.add_argument("pipelines", nargs="*", help="pipelines JSON file(s)")
    v.add_argument("--rules", help="rules JSON (default: the bundled rules)")
    v.add_argument("--strict", action="store_true", help="treat warnings as errors")
    v.set_defaults(fn=_cmd_validate)

    r = sub.add_parser("rules", help="list the rule catalogue")
    r.add_argument("--rules", help="rules JSON (default: the bundled rules)")
    r.add_argument("--tag", help="only rules with this tag")
    r.add_argument("--check", help="only rules using this check type")
    r.add_argument("--json", action="store_true", help="machine-readable output")
    r.set_defaults(fn=_cmd_rules)

    c = sub.add_parser("checks", help="show the params each check type accepts")
    c.add_argument("names", nargs="*", help="check types (default: all)")
    c.set_defaults(fn=_cmd_checks)

    args = ap.parse_args(argv)
    return int(args.fn(args))


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
