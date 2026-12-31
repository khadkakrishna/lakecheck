"""Parameter specs, rule-definition validation, run-argument validation, the CLI and the new checks."""
import json
import re
from datetime import datetime, timezone

import pytest

from lakecheck import ConfigError, checks, rowlevel
from lakecheck import config_validation as cv
from lakecheck.cli import main as cli
from lakecheck.engine import History, RunContext, evaluate_table
from lakecheck.params import ONE_OF, ORDERED, SPECS, validate_params
from lakecheck.profiler import ProfileOptions
from lakecheck.rules import Rule, load_rules_json
from lakecheck.runner import RunResult, _history_days, _positive_int
from lakecheck.scorecard import load_scorecard_config

CTX = RunContext("run1", datetime(2026, 1, 1, tzinfo=timezone.utc), "pipe")
COLS = [{"name": "id", "type": "bigint"}, {"name": "amount", "type": "double"},
        {"name": "card_number", "type": "string"}, {"name": "ts", "type": "timestamp"}]


@pytest.fixture(scope="module")
def rules():
    return {r.rule_id: r for r in load_rules_json()}


def engine(rules_, overrides, values=None):
    run_query = lambda exprs: {a: (values or {}).get(a, 0) for a in exprs}
    issues, _, results = evaluate_table(CTX, "main.s.t", COLS, rules_, overrides, run_query, History(),
                                        run_sql=lambda q: 0)
    return issues, results


# ---- spec / catalogue consistency -----------------------------------------------------------------

def test_every_check_has_a_param_spec():
    assert set(SPECS) == checks.KNOWN_CHECKS
    for check in list(ONE_OF) + list(ORDERED):
        assert check in SPECS
        for key in ONE_OF.get(check, ()) + tuple(k for pair in ORDERED.get(check, ()) for k in pair):
            assert key in SPECS[check], (check, key)


def test_every_count_check_accepts_max_fail_pct():
    for check in checks.COUNT_CHECKS:
        assert "max_fail_pct" in SPECS[check], check


def test_bundled_rule_params_are_valid(rules):
    for r in rules.values():
        assert validate_params(r.check, r.params, complete=False) == ([], []), r.rule_id


# ---- validate_params ------------------------------------------------------------------------------

@pytest.mark.parametrize("check,params,needle", [
    ("in_range", {"mn": 0}, "unknown param 'mn' for check 'in_range' (did you mean 'min'?)"),
    ("not_null", {"max_fail_pct": 150}, "'max_fail_pct' must be <= 100"),
    ("not_null", {"max_fail_pct": -1}, "'max_fail_pct' must be >= 0"),
    ("not_null", {"max_fail_pct": "5"}, "'max_fail_pct' must be a number"),
    ("not_null", {"max_fail_pct": True}, "'max_fail_pct' must be a number"),
    ("row_count_min", {"min_rows": 1.5}, "'min_rows' must be an integer"),
    ("in_range", {"min": 10, "max": 1}, "'min' (10) must be <= 'max' (1)"),
    ("in_range", {}, "needs at least one of params ['min', 'max']"),
    ("accepted_values", {"values": []}, "'values' must not be empty"),
    ("accepted_values", {}, "missing required param 'values'"),
    ("aggregate_between", {"agg": "avg"}, "'agg' must be one of"),
    ("row_count_anomaly", {"direction": "up"}, "'direction' must be one of ['both', 'high', 'low']"),
    ("referential_integrity", {"ref_table": "a b", "ref_column": "id"}, "Invalid table name"),
    ("custom_sql", {"query": "DROP TABLE x"}, "single SELECT"),
    ("column_name_pattern", {"pattern": "("}, "not a valid regular expression"),
    ("aggregate_match", {"ref_table": "a.b.c", "group_by": ["d"], "ref_group_by": []}, "same length"),
    ("required_columns", {"types": {"id": 1}}, "string -> string"),
    ("missing_periods", {"grain": "days"}, "did you mean 'day'?"),
    ("referential_integrity", {"ref_table": "a.b.c", "ref_column": "id", "broadcast_ref": "yes"}, "true or false"),
])
def test_param_errors(check, params, needle):
    errors, _ = validate_params(check, params)
    assert any(needle in e for e in errors), errors


def test_valid_params_and_name_is_always_allowed():
    assert validate_params("in_range", {"min": 0, "name": "x", "max_fail_pct": 1}) == ([], [])
    assert validate_params("distinct_count", {"min_distinct": None}) == ([], [])   # null disables a bound
    assert validate_params("schema_drift", {}) == ([], [])


def test_incomplete_defaults_are_allowed_until_merged():
    assert validate_params("accepted_values", {"values": []}, complete=False) == ([], [])
    assert validate_params("in_range", {}, complete=False) == ([], [])
    assert validate_params("in_range", {"mn": 1}, complete=False)[0]                 # typos still caught


def test_java_only_regex_is_a_warning_not_an_error():
    errors, warnings = validate_params("regex_match", {"pattern": r"\p{Alpha}+"})
    assert errors == [] and "Java regex" in warnings[0]


# ---- rule definitions -----------------------------------------------------------------------------

def test_rule_definition_problems_are_all_reported(tmp_path):
    p = tmp_path / "rules.json"
    p.write_text(json.dumps([
        {"rule_id": "A", "check": "in_range", "params": {"mn": 0}},
        {"rule_id": "B", "check": "not_null", "applies_to": {"column_regex": "("}},
        {"rule_id": "C", "check": "not_null", "applies_to": {"data_types": ["text"]}, "tags": "x"},
        {"rule_id": "D", "check": "not_null", "sevrity": "high"},
        {"rule_id": "E", "check": "row_count_min", "scope": "table", "applies_to": {"column_regex": "id"}},
    ]))
    with pytest.raises(ConfigError) as ei:
        load_rules_json(str(p))
    text = str(ei.value)
    assert "[0] A: params: unknown param 'mn'" in text
    assert "[1] B: applies_to: 'column_regex' is not a valid regular expression" in text
    assert "unknown data type 'text'" in text and "C: tags must be a list of strings" in text
    assert "[3] D: unknown key(s) ['sevrity']" in text
    assert "only apply to column-scope rules" in text
    assert len(ei.value.errors) == 6
    assert isinstance(ei.value, ValueError)  # existing `except ValueError` handlers still work


def test_rule_needs_id_and_check():
    with pytest.raises(ValueError, match="'rule_id' and 'check' are required"):
        Rule.from_dict({"rule_id": "X"})


# ---- pipeline config: params are validated against the merged rule defaults ------------------------

def _cfg(**table):
    return {"pipelines": [{"pipeline_name": "p", "tables": [{"table": "main.s.t", **table}]}]}


def test_override_params_are_validated(rules):
    R = list(rules.values())
    errors, _ = cv.validate_overrides({"IN_RANGE": {"columns": ["a"], "params": {"mn": 0}},
                                       "ACCEPTED_VALUES": {"columns": ["s"]},
                                       "NOT_NULL_COLUMNS": {"columns": ["a"], "params": {"max_fail_pct": 200}}}, R)
    text = "\n".join(errors)
    assert "overrides.IN_RANGE.params: unknown param 'mn'" in text
    assert "overrides.ACCEPTED_VALUES.params: 'values' must not be empty" in text   # only the empty default
    assert "overrides.NOT_NULL_COLUMNS.params: 'max_fail_pct' must be <= 100" in text
    assert cv.validate_overrides({"LATITUDE_RANGE": {"params": {"max_fail_pct": 1}}}, R) == ([], [])


def test_table_field_types(rules):
    R = list(rules.values())
    errors, _ = cv.validate_pipeline_config(_cfg(where_clause=5, enabled="yes"), R)
    assert any("'where_clause' must be a non-empty SQL string" in e for e in errors)
    assert any("'enabled' must be true or false" in e for e in errors)
    errors, _ = cv.validate_pipeline_config(_cfg(overrides={"NOT_NULL_COLUMNS": {"columns": ["a"], "filter": " "}}), R)
    assert any("'filter' must be a non-empty SQL string" in e for e in errors)
    errors, _ = cv.validate_pipeline_config({"pipelines": [{"pipeline_name": "p", "tables": [{"table": 7}]}]}, R)
    assert any("'table' must be a string" in e for e in errors)


# ---- engine and split(): stored config that bypassed validation ------------------------------------

def test_engine_reports_bad_params_as_config_error(rules):
    issues, results = engine([rules["IN_RANGE"]], {"IN_RANGE": {"columns": ["amount"], "params": {"mn": 0}}})
    assert [(i.issue_type, i.column_name) for i in issues] == [("CONFIG_ERROR", "amount")]
    assert "invalid params: unknown param 'mn'" in issues[0].message and results == []


def test_engine_reports_non_object_override(rules):
    issues, _ = engine([rules["SQL_EXPRESSION"]], {"SQL_EXPRESSION": ["amount > 0"]})
    assert issues[0].issue_type == "CONFIG_ERROR" and "must be an object" in issues[0].message


def test_unconfigured_rule_with_incomplete_defaults_stays_quiet(rules):
    issues, _ = engine([rules["ACCEPTED_VALUES"], rules["IN_RANGE"]], {})
    assert issues == []
    plan = rowlevel.plan_row_conditions([rules["ACCEPTED_VALUES"]], COLS, {})
    assert plan.conditions == [] and plan.skipped == []


def test_split_skips_bad_params(rules):
    plan = rowlevel.plan_row_conditions([rules["IN_RANGE"]], COLS, {"IN_RANGE": {"columns": ["amount"],
                                                                                "params": {"min": 5, "max": 1}}})
    assert plan.conditions == [] and "must be <=" in plan.skipped[0][1]


# ---- run arguments ----------------------------------------------------------------------------------

def test_severity_arguments_are_validated():
    r = RunResult("r")
    with pytest.raises(ValueError, match=r"min_severity must be one of \['low', 'medium', 'high', 'critical'\]"):
        r.raise_if("severe")
    assert r.count("high") == 0


@pytest.mark.parametrize("bad", [0, -1, 1.5, "4", True])
def test_max_parallelism_must_be_a_positive_int(bad):
    with pytest.raises(ValueError, match="max_parallelism"):
        _positive_int(bad, "max_parallelism")


def test_history_window_covers_longest_lookback(rules):
    R = list(rules.values())
    assert _history_days(R, []) == 90
    tgt = {"overrides": json.dumps({"ROW_COUNT_ANOMALY": {"params": {"lookback_days": 180}}})}
    assert _history_days(R, [tgt]) == 181
    assert _history_days(R, [{"overrides": {"MEAN_ANOMALY": [{"columns": ["a"], "params": {"lookback_days": 120}}]}}]) == 121
    assert _history_days(R, [{"overrides": "not json"}]) == 90


def test_profile_options_are_validated():
    with pytest.raises(ValueError) as ei:
        ProfileOptions(sample_fraction=0, max_null_ratio=2, limit=-1, where="  ")
    text = str(ei.value)
    for needle in ("sample_fraction must be > 0 and <= 1", "max_null_ratio must be >= 0 and <= 1",
                   "limit must be > 0", "where must be a non-empty SQL string"):
        assert needle in text
    ProfileOptions(sample_fraction=1.0)


def test_scorecard_config_shape(tmp_path):
    p = tmp_path / "s.json"
    for doc, needle in [({}, "non-empty 'dimensions'"),
                        ({"dimensions": [{"dimension": "validity", "target": ">9"}]}, "missing ['weight']"),
                        ({"dimensions": [{"dimension": "v", "weight": "10", "target": ">9"}]}, "weight must be a number"),
                        ({"dimensions": [{"dimension": "v", "weight": 1, "target": ">9", "wieght": 2}]}, "unknown key")]:
        p.write_text(json.dumps(doc))
        with pytest.raises(ValueError, match=re.escape(needle)):
            load_scorecard_config(str(p))


# ---- new checks -------------------------------------------------------------------------------------

def _luhn_ok(s: str) -> bool:
    """Reference implementation, to cross-check the SQL in the integration tests."""
    d = s.replace(" ", "").replace("-", "")
    if not d.isdigit() or not 12 <= len(d) <= 19:
        return False
    total = sum(int(c) if i % 2 == 0 else (int(c) * 2 - 9 if int(c) > 4 else int(c) * 2)
                for i, c in enumerate(reversed(d)))
    return total % 10 == 0


def test_luhn_reference_and_sql_shape():
    assert _luhn_ok("4111 1111 1111 1111") and _luhn_ok("5500-0000-0000-0004")
    assert not _luhn_ok("4111111111111112") and not _luhn_ok("1234") and not _luhn_ok("4111x11111111111")
    cond = checks.row_condition("luhn", "card", {})
    assert cond.startswith("`card` IS NOT NULL") and "% 10 != 0" in cond and "rlike '^[0-9]{12,19}$'" in cond


def test_new_rules_apply_by_column_name(rules):
    from lakecheck.rules import applicable_columns
    cols = [{"name": n, "type": "string"} for n in
            ("card_number", "cc_num", "pan", "company", "payload", "attrs_json", "notes")]
    assert applicable_columns(rules["CARD_NUMBER_LUHN"], cols) == ["card_number", "cc_num", "pan"]
    assert applicable_columns(rules["VALID_JSON"], cols) == ["payload", "attrs_json"]
    assert applicable_columns(rules["NO_MISSING_PERIODS"], cols) == []          # needs explicit columns


@pytest.mark.parametrize("grain,needle", [("hour", "date_trunc('HOUR'"), ("day", "datediff"),
                                          ("week", "date_trunc('WEEK'"), ("month", "months_between")])
def test_missing_periods_sql(grain, needle):
    sql = checks.build_column_probe("missing_periods", "ts", {"grain": grain})
    assert needle in sql and "count(DISTINCT" in sql


def test_missing_periods_evaluation(rules):
    r = rules["NO_MISSING_PERIODS"]
    issues, results = engine([r], {"NO_MISSING_PERIODS": {"columns": ["ts"]}}, values={"p0": 3})
    assert issues[0].issue_type == "RULE_BREACH" and "3 day(s) with no rows" in issues[0].message
    assert results[0].score == 0.0
    issues, results = engine([r], {"NO_MISSING_PERIODS": {"columns": ["ts"], "params": {"max_missing": 3}}},
                             values={"p0": 3})
    assert issues == [] and results[0].passed
    assert checks.evaluate_probe("missing_periods", None, 0, {})[0] is False      # empty: nothing to judge


# ---- CLI --------------------------------------------------------------------------------------------

def test_cli_validate(tmp_path, capsys):
    assert cli(["validate", "examples/pipelines.json"]) == 0
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps(_cfg(overrides={"IN_RANGE": {"columns": ["a"], "params": {"mn": 0}}})))
    assert cli(["validate", str(bad)]) == 1
    assert "unknown param 'mn'" in capsys.readouterr().err
    warn = tmp_path / "warn.json"
    warn.write_text(json.dumps(_cfg(include_rules=["ROW_COUNT_MIN"], overrides={"UNIQUE_KEY": {"columns": ["id"]}})))
    assert cli(["validate", str(warn)]) == 0 and cli(["validate", "--strict", str(warn)]) == 1


def test_cli_rules_and_checks(capsys):
    assert cli(["rules", "--tag", "privacy", "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert {r["rule_id"] for r in listed} >= {"PII_SSN_IN_TEXT"} and all(r["auto"] for r in listed)
    assert cli(["checks", "in_range"]) == 0
    out = capsys.readouterr().out
    assert "max_fail_pct" in out and "at least one of min, max" in out
    assert cli(["checks", "nope"]) == 1
