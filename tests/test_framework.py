import json
from datetime import datetime, timezone

import pytest

from lakecheck import checks
from lakecheck.anomaly import detect
from lakecheck.engine import History, RunContext, evaluate_table
from lakecheck.rules import Rule, applicable_columns, load_rules_json, select_rules, type_category

CTX = RunContext("run1", datetime(2026, 1, 1, tzinfo=timezone.utc), "pipe")
COLS = [
    {"name": "order_id", "type": "bigint"},
    {"name": "email", "type": "string"},
    {"name": "amount", "type": "decimal(10,2)"},
    {"name": "updated_at", "type": "timestamp"},
]


@pytest.fixture(scope="module")
def rules():
    return {r.rule_id: r for r in load_rules_json()}


def fake_query(results):
    """Return a run_query that maps each requested expr to a canned value by substring."""
    def run(exprs):
        out = {}
        for alias, expr in exprs.items():
            out[alias] = next((v for k, v in results.items() if k in expr or k == alias), 0)
        return out
    return run


# ---- rules ---------------------------------------------------------------------------

def test_default_rules_load_and_validate(rules):
    assert len(rules) >= 10 and "ROW_COUNT_MIN" in rules


def test_duplicate_rule_ids_rejected(tmp_path):
    p = tmp_path / "r.json"
    p.write_text('[{"rule_id":"A","check":"not_null"},{"rule_id":"A","check":"not_null"}]')
    with pytest.raises(ValueError, match="Duplicate"):
        load_rules_json(str(p))


def test_unknown_check_rejected():
    with pytest.raises(ValueError, match="unknown check"):
        Rule.from_dict({"rule_id": "X", "check": "nope"})


def test_select_by_ids_tags_exclude(rules):
    allr = list(rules.values())
    assert {r.rule_id for r in select_rules(allr, ["ROW_COUNT_MIN"])} == {"ROW_COUNT_MIN"}
    tagged = select_rules(allr, include_tags=["volume"])
    assert {"ROW_COUNT_MIN", "ROW_COUNT_ANOMALY", "ROW_COUNT_CHANGE"} <= {r.rule_id for r in tagged}
    assert all("volume" in r.tags for r in tagged)
    assert "SCHEMA_DRIFT" not in {r.rule_id for r in select_rules(allr, ["*"], ["SCHEMA_DRIFT"])}
    with pytest.raises(ValueError, match="Unknown"):
        select_rules(allr, ["NOPE"])


def test_disabled_rule_not_selected(rules):
    r = Rule.from_dict({"rule_id": "OFF", "check": "not_null", "enabled": False})
    assert select_rules([r]) == []


def test_applicability(rules):
    assert applicable_columns(rules["NOT_NULL_KEYS"], COLS) == ["order_id"]
    assert applicable_columns(rules["NON_NEGATIVE_AMOUNTS"], COLS) == ["amount"]
    assert applicable_columns(rules["EMAIL_FORMAT"], COLS) == ["email"]
    assert applicable_columns(rules["UNIQUE_KEY"], COLS) == []
    assert applicable_columns(rules["UNIQUE_KEY"], COLS, ["order_id"]) == ["order_id"]
    assert type_category("decimal(10,2)") == "numeric" and type_category("array<int>") == "complex"


# ---- checks / sql ---------------------------------------------------------------------

def test_table_name_validation():
    assert checks.quote_table("main.sales.orders") == "`main`.`sales`.`orders`"
    for bad in ["a.b.c.d", "x; DROP TABLE y", "a b"]:
        with pytest.raises(ValueError):
            checks.quote_table(bad)


def test_literal_escaping():
    assert checks.sql_literal("o'brien\\d") == "'o\\'brien\\\\d'"
    assert "NOT IN ('a', 'b')" in checks.build_column_probe("accepted_values", "s", {"values": ["a", "b"]})


def test_schema_diff():
    sig = lambda **kw: checks.schema_signature([{"name": k, "type": v} for k, v in kw.items()])
    assert checks.schema_diff(sig(a="int"), sig(a="int")) is None
    d = checks.schema_diff(sig(a="int", b="decimal(10,2)"), sig(a="bigint", c="int"))
    assert "added=['c']" in d and "removed=['b']" in d and "a: int->bigint" in d


# ---- anomaly --------------------------------------------------------------------------

def test_anomaly_detection():
    hist = [100, 102, 98, 101, 99, 100, 103, 97]
    assert detect(100, hist).is_anomaly is False
    assert detect(10, hist).is_anomaly is True
    assert detect(10, hist[:3]).is_anomaly is False  # not enough history
    assert detect(500, hist, direction="low").is_anomaly is False
    flat = [100.0] * 10
    assert detect(100, flat).is_anomaly is False
    assert detect(50, flat, min_rel_diff=0.05).is_anomaly is True
    assert detect(101, flat, min_rel_diff=0.05).is_anomaly is False


# ---- engine end-to-end ------------------------------------------------------------------

def run_engine(rules_, results, overrides=None, history=None, total=1000, sql=None, cols=None):
    issues, metrics, _ = run_engine_full(rules_, results, overrides, history, total, sql, cols)
    return issues, metrics


def run_engine_full(rules_, results, overrides=None, history=None, total=1000, sql=None, cols=None):
    results = {"row_count": total, **results}
    sql = sql or {}
    run_sql = lambda q: next((v for k, v in sql.items() if k in q), 0)
    return evaluate_table(CTX, "main.s.t", cols or COLS, rules_, overrides or {}, fake_query(results),
                          history or History(), run_sql=run_sql, where="d = 1")


def test_rule_breach_reported(rules):
    sel = [rules["NOT_NULL_KEYS"], rules["ROW_COUNT_MIN"]]
    issues, metrics = run_engine(sel, {"`order_id` IS NULL": 50}, total=1000)
    assert len(issues) == 1
    i = issues[0]
    assert (i.rule_id, i.column_name, i.issue_type, i.failed_count, i.total_count) == \
           ("NOT_NULL_KEYS", "order_id", "RULE_BREACH", 50, 1000)
    assert any(m.metric == "row_count" and m.value == 1000 for m in metrics)


def test_clean_table_has_no_issues(rules):
    issues, _ = run_engine(list(rules.values()), {}, overrides={})
    assert issues == []


def test_empty_table_breaches_row_count_min(rules):
    issues, _ = run_engine([rules["ROW_COUNT_MIN"]], {}, total=0)
    assert [i.rule_id for i in issues] == ["ROW_COUNT_MIN"]


def test_override_columns_and_params(rules):
    ov = {"UNIQUE_KEY": {"columns": ["order_id", "ghost"]},
          "FRESHNESS": {"columns": ["updated_at"], "params": {"max_age_hours": 6}}}
    issues, _ = run_engine([rules["UNIQUE_KEY"], rules["FRESHNESS"]],
                           {"count(DISTINCT": 7, "timestampdiff": 30}, overrides=ov)
    by_rule = {(i.rule_id, i.column_name): i for i in issues}
    assert by_rule[("UNIQUE_KEY", "order_id")].failed_count == 7
    assert by_rule[("UNIQUE_KEY", "ghost")].issue_type == "CONFIG_ERROR"
    assert "30h old" in by_rule[("FRESHNESS", "updated_at")].message


def test_explicit_rule_without_config_is_skipped(rules):
    issues, _ = run_engine([rules["UNIQUE_KEY"]], {})
    assert issues == []


def test_row_count_anomaly_uses_history(rules):
    h = History(numeric={("", "row_count"): [1000.0, 1010, 990, 1005, 995, 1000, 1002]})
    issues, _ = run_engine([rules["ROW_COUNT_ANOMALY"]], {}, history=h, total=100)
    assert issues and issues[0].issue_type == "ANOMALY"
    issues, _ = run_engine([rules["ROW_COUNT_ANOMALY"]], {}, history=h, total=1001)
    assert issues == []


def test_null_pct_anomaly(rules):
    h = History(numeric={("email", "null_pct"): [1.0, 1.2, 0.8, 1.1, 0.9, 1.0, 1.0]})
    # email is column index 1 -> alias nulls_1 ; 400/1000 = 40% null
    issues, _ = run_engine([rules["NULL_PCT_ANOMALY"]], {"nulls_1": 400}, history=h)
    assert [(i.column_name, i.issue_type) for i in issues] == [("email", "ANOMALY")]


def test_schema_drift(rules):
    old = checks.schema_signature(COLS[:3])
    issues, _ = run_engine([rules["SCHEMA_DRIFT"]], {}, history=History(schema_signature=old))
    assert "added=['updated_at']" in issues[0].message
    issues, _ = run_engine([rules["SCHEMA_DRIFT"]], {}, history=History())  # first run: no baseline
    assert issues == []


def test_bad_rule_params_become_config_error(rules):
    issues, _ = run_engine([rules["ACCEPTED_VALUES"]], {},
                           overrides={"ACCEPTED_VALUES": {"columns": ["email"]}})
    assert issues[0].issue_type == "CONFIG_ERROR"


# ---- expanded catalogue ---------------------------------------------------------------------

import re


def test_rule_count_and_unique_ids(rules):
    assert len(rules) >= 50


@pytest.mark.parametrize("rule_id,good,bad", [
    ("UUID_FORMAT", ["123e4567-e89b-12d3-a456-426614174000"], ["123e4567", "xyz"]),
    ("IPV4_FORMAT", ["10.0.0.1", "255.255.255.255"], ["256.1.1.1", "1.2.3", "::1"]),
    ("URL_FORMAT", ["https://a.com/x?y=1"], ["a.com", "http://"]),
    ("PHONE_FORMAT", ["+1 (555) 123-4567", "5551234567"], ["abc", "12"]),
    ("COUNTRY_CODE_ISO2", ["US"], ["usa", "U"]),
    ("CURRENCY_CODE_ISO4217", ["USD"], ["us", "usd"]),
    ("EMAIL_FORMAT", ["a@b.co"], ["a@b", "a b@c.d"]),
])
def test_format_patterns(rules, rule_id, good, bad):
    rx = re.compile(rules[rule_id].params["pattern"])
    assert all(rx.search(g) for g in good)
    assert not any(rx.search(b) for b in bad)


@pytest.mark.parametrize("rule_id,hit,miss", [
    ("PII_SSN_IN_TEXT", "my ssn is 123-45-6789 ok", "order 12-345"),
    ("PII_CARD_IN_TEXT", "card 4111 1111 1111 1111", "call 555-1234"),
    ("PII_EMAIL_IN_TEXT", "mail bob@x.com pls", "no address here"),
])
def test_pii_patterns(rules, rule_id, hit, miss):
    rx = re.compile(rules[rule_id].params["pattern"])
    assert rx.search(hit) and not rx.search(miss)


def test_every_default_rule_builds_without_error(rules):
    """Smoke: each rule, given plausible overrides, plans and evaluates with no CONFIG_ERROR."""
    cols = COLS + [{"name": "ratio", "type": "double"}, {"name": "country_code", "type": "string"}]
    ov = {
        "NOT_NULL_COLUMNS": {"columns": ["email"]}, "POSITIVE_VALUES": {"columns": ["amount"]},
        "STRING_LENGTH": {"columns": ["email"], "params": {"max_length": 50}},
        "ACCEPTED_VALUES": {"columns": ["email"], "params": {"values": ["a"]}},
        "IN_RANGE": {"columns": ["amount"], "params": {"min": 0}},
        "UNIQUE_KEY": {"columns": ["order_id"]},
        "FRESHNESS": {"columns": ["updated_at"]},
        "REFERENTIAL_INTEGRITY": {"columns": ["order_id"], "params": {"ref_table": "main.s.ref", "ref_column": "id"}},
        "NOT_CONSTANT": {"columns": ["email"]}, "DISTINCT_COUNT_BETWEEN": {"columns": ["email"], "params": {"max_distinct": 9}},
        **{k: {"columns": ["amount"], "params": {"min": 0, "max": 1}} for k in
           ["MEAN_BETWEEN", "STDDEV_BETWEEN", "SUM_BETWEEN", "MIN_BETWEEN", "MAX_BETWEEN", "MEDIAN_BETWEEN"]},
        "MEAN_ANOMALY": {"columns": ["amount"]}, "DISTINCT_COUNT_ANOMALY": {"columns": ["email"]},
        "COMPOSITE_UNIQUE": {"columns": ["order_id", "email"]},
        "SQL_EXPRESSION": {"params": {"expression": "amount >= 0"}},
        "AGGREGATE_EXPRESSION": {"params": {"expression": "sum(amount)", "min": 0}},
        "ROW_COUNT_MAX": {"params": {"max_rows": 10 ** 9}},
        "ROW_COUNT_MATCH": {"params": {"ref_table": "main.s.ref"}},
        "REQUIRED_COLUMNS": {"columns": ["order_id"]},
        "COLUMN_COUNT_BETWEEN": {"params": {"min": 1, "max": 99}},
    }
    issues, _ = run_engine(list(rules.values()), {}, overrides=ov, cols=cols, sql={"LEFT ANTI": 0, "main.s.ref": 1000})
    assert [i for i in issues if i.issue_type in ("CONFIG_ERROR", "EXECUTION_ERROR")] == []


def test_requires_override_rules_skip_when_unconfigured(rules):
    sel = [rules[i] for i in ("SQL_EXPRESSION", "COMPOSITE_UNIQUE", "ROW_COUNT_MAX", "REQUIRED_COLUMNS")]
    issues, _ = run_engine(sel, {})
    assert issues == []


def test_multiple_instances_of_one_rule(rules):
    ov = {"SQL_EXPRESSION": [
        {"params": {"name": "amount sane", "expression": "amount >= 0"}},
        {"params": {"name": "ts order", "expression": "updated_at >= created_at"}}]}
    # both exprs are different -> different probe aliases; fail the second one only
    issues, _ = run_engine([rules["SQL_EXPRESSION"]], {"created_at": 12}, overrides=ov)
    assert [(i.rule_name, i.failed_count) for i in issues] == [("ts order", 12)]


def test_composite_unique_and_unknown_column(rules):
    issues, _ = run_engine([rules["COMPOSITE_UNIQUE"]], {"count(DISTINCT struct": 4},
                           overrides={"COMPOSITE_UNIQUE": {"columns": ["order_id", "email"]}})
    assert issues[0].failed_count == 4 and issues[0].column_name is None
    issues, _ = run_engine([rules["COMPOSITE_UNIQUE"]], {},
                           overrides={"COMPOSITE_UNIQUE": {"columns": ["order_id", "nope"]}})
    assert issues[0].issue_type == "CONFIG_ERROR" and "nope" in issues[0].message


def test_aggregate_between(rules):
    ov = {"MEAN_BETWEEN": {"columns": ["amount"], "params": {"min": 10, "max": 20}}}
    issues, metrics = run_engine([rules["MEAN_BETWEEN"]], {"avg(": 25.0}, overrides=ov)
    assert issues and "mean = 25" in issues[0].message
    assert any(m.metric == "mean" and m.column_name == "amount" and m.value == 25.0 for m in metrics)
    issues, _ = run_engine([rules["MEAN_BETWEEN"]], {"avg(": 15.0}, overrides=ov)
    assert issues == []


def test_mean_anomaly_shares_history_key(rules):
    h = History(numeric={("amount", "mean"): [50.0, 51, 49, 50, 52, 48, 50]})
    ov = {"MEAN_ANOMALY": {"columns": ["amount"]}}
    issues, _ = run_engine([rules["MEAN_ANOMALY"]], {"avg(": 500.0}, overrides=ov, history=h)
    assert issues and issues[0].issue_type == "ANOMALY"
    issues, _ = run_engine([rules["MEAN_ANOMALY"]], {"avg(": 50.5}, overrides=ov, history=h)
    assert issues == []


def test_distinct_count_rules(rules):
    ov = {"NOT_CONSTANT": {"columns": ["email"]}}
    issues, _ = run_engine([rules["NOT_CONSTANT"]], {"approx_count_distinct": 1}, overrides=ov)
    assert issues and issues[0].rule_id == "NOT_CONSTANT"
    issues, _ = run_engine([rules["NOT_CONSTANT"]], {"approx_count_distinct": 5}, overrides=ov)
    assert issues == []


def test_referential_integrity_side_query(rules):
    ov = {"REFERENTIAL_INTEGRITY": {"columns": ["order_id"], "params": {"ref_table": "main.s.ref", "ref_column": "id"}}}
    issues, _ = run_engine([rules["REFERENTIAL_INTEGRITY"]], {}, overrides=ov, sql={"LEFT ANTI JOIN": 30})
    assert issues[0].failed_count == 30 and issues[0].column_name == "order_id"
    q = checks.build_side_query("referential_integrity", "`t`", "d = 1", "order_id",
                                {"ref_table": "main.s.ref", "ref_column": "id"}, 0)
    assert "d = 1" in q and "LEFT ANTI JOIN `main`.`s`.`ref`" in q and "`order_id` IS NOT NULL" in q


def test_row_count_match(rules):
    ov = {"ROW_COUNT_MATCH": {"params": {"ref_table": "main.s.src"}}}
    issues, _ = run_engine([rules["ROW_COUNT_MATCH"]], {}, overrides=ov, sql={"`src`": 2000}, total=1000)
    assert issues and "ratio 0.500" in issues[0].message
    issues, _ = run_engine([rules["ROW_COUNT_MATCH"]], {}, overrides=ov, sql={"`src`": 1000}, total=1000)
    assert issues == []


def test_schema_only_checks(rules):
    ov = {"REQUIRED_COLUMNS": {"columns": ["order_id", "ghost"], "params": {"types": {"order_id": "int"}}}}
    issues, _ = run_engine([rules["REQUIRED_COLUMNS"]], {}, overrides=ov)
    assert "missing columns ['ghost']" in issues[0].message and "order_id: bigint" in issues[0].message
    cols = COLS + [{"name": "CamelCase", "type": "string"}, {"name": "user_password", "type": "string"}]
    issues, _ = run_engine([rules["SNAKE_CASE_COLUMN_NAMES"], rules["SENSITIVE_COLUMN_NAMES"]], {}, cols=cols)
    assert {i.rule_id for i in issues} == {"SNAKE_CASE_COLUMN_NAMES", "SENSITIVE_COLUMN_NAMES"}
    issues, _ = run_engine([rules["SNAKE_CASE_COLUMN_NAMES"]], {})
    assert issues == []


def test_row_count_change(rules):
    h = History(numeric={("", "row_count"): [1000.0]})
    issues, _ = run_engine([rules["ROW_COUNT_CHANGE"]], {}, history=h, total=300)
    assert issues and "-70.0%" in issues[0].message
    issues, _ = run_engine([rules["ROW_COUNT_CHANGE"]], {}, history=h, total=900)
    assert issues == []
    issues, _ = run_engine([rules["ROW_COUNT_CHANGE"]], {}, history=History(), total=1)  # no prior run
    assert issues == []


def test_type_regex_limits_nan_check_to_floats(rules):
    cols = COLS + [{"name": "ratio", "type": "double"}]
    assert applicable_columns(rules["NO_NAN_INF"], cols) == ["ratio"]


def test_placeholder_nulls_sql(rules):
    sql = checks.build_column_probe("not_in_list", "name", rules["PLACEHOLDER_NULLS"].params)
    assert "lower(trim(cast(`name` AS string))) IN ('null'" in sql and "'n/a'" in sql


def test_aggregate_whitelist_blocks_injection():
    with pytest.raises(ValueError):
        checks.build_column_probe("aggregate_between", "c", {"agg": "avg(c); DROP TABLE x"})


def test_metrics_are_deduplicated(rules):
    ov = {"MEAN_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 99}},
          "MEAN_ANOMALY": {"columns": ["amount"]}}
    _, metrics = run_engine([rules["MEAN_BETWEEN"], rules["MEAN_ANOMALY"]], {"avg(": 5.0}, overrides=ov)
    keys = [(m.column_name, m.metric) for m in metrics]
    assert len(keys) == len(set(keys))


# ---- scorecard ---------------------------------------------------------------------------------

from lakecheck.engine import CheckResult
from lakecheck.runner import RunResult
from lakecheck.scorecard import DimensionSpec, build_scorecard, load_scorecard_config

SAMPLE = {"accuracy": (92, 10), "completeness": (96, 10), "consistency": (85, 10),
          "timeliness": (91, 10), "validity": (97, 10), "uniqueness": (98, 10)}


def test_scorecard_matches_reference_table():
    sc = build_scorecard(SAMPLE)
    assert [(r.dimension, r.weight, r.target, r.current, r.score, r.target_met) for r in sc.rows] == [
        ("accuracy", 25, ">95", 92, 23.0, False), ("completeness", 20, ">98", 96, 19.2, False),
        ("consistency", 15, ">90", 85, 12.8, False), ("timeliness", 15, ">95", 91, 13.7, False),
        ("validity", 15, ">98", 97, 14.6, False), ("uniqueness", 10, ">99", 98, 9.8, False)]
    assert sc.overall == 93.1 and sc.weight_total == 100
    text = sc.to_text()
    assert "Accuracy" in text and "% matching reference source" in text and "OVERALL" in text and "93.1" in text
    md = sc.to_markdown()
    assert md.splitlines()[0] == "| Dimension | Metric | Weight | Target | Current | Score |"
    assert "| **OVERALL** |  | **100%** |  |  | **93.1** |" in md


def test_scorecard_target_met_and_operators():
    sc = build_scorecard({"accuracy": (96, 1), "completeness": (98, 1)})
    by = {r.dimension: r for r in sc.rows}
    assert by["accuracy"].target_met is True      # 96 > 95
    assert by["completeness"].target_met is False  # 98 is not > 98
    spec = DimensionSpec("x", "m", 10, ">=99.5")
    assert spec.parse_target() == (">=", 99.5)
    with pytest.raises(ValueError):
        DimensionSpec("x", "m", 10, "about 95").parse_target()


def test_scorecard_missing_dimension_is_rescaled_not_zeroed():
    sc = build_scorecard({"accuracy": (100, 3), "validity": (100, 3)})
    assert sc.overall == 100.0                    # not 40
    assert "timeliness" in sc.not_scored
    assert "n/a" in sc.to_text() and "No checks ran for" in sc.to_markdown()
    assert build_scorecard({}).overall is None


def test_scorecard_unknown_rule_dimension_is_reported():
    sc = build_scorecard({"accuracy": (90, 1), "weirdness": (50, 4)})
    assert sc.ignored_dimensions == ["weirdness"]


def test_scorecard_config_validation(tmp_path):
    p = tmp_path / "s.json"
    p.write_text('{"dimensions": [{"dimension": "a", "weight": 1, "target": ">9"}, {"dimension": "a", "weight": 1, "target": ">9"}]}')
    with pytest.raises(ValueError, match="Duplicate"):
        load_scorecard_config(str(p))
    p.write_text('{"dimensions": [{"dimension": "a", "weight": 1, "target": "nine"}]}')
    with pytest.raises(ValueError, match="target"):
        load_scorecard_config(str(p))


def test_every_rule_dimension_is_in_default_scorecard(rules):
    dims = {s.dimension for s in load_scorecard_config()}
    assert {r.dimension for r in rules.values()} <= dims
    assert dims == {"accuracy", "completeness", "consistency", "timeliness", "validity", "uniqueness"}


def test_html_escapes_and_shows_status():
    sc = build_scorecard({"accuracy": (99, 1), "completeness": (50, 1)},
                         [DimensionSpec("accuracy", "<b>x</b>", 50, ">95"), DimensionSpec("completeness", "m", 50, ">98")])
    h = sc.to_html()
    assert "&lt;b&gt;x&lt;/b&gt;" in h and "&#10003;" in h and "&#10007;" in h


def test_engine_check_scores(rules):
    ov = {"UNIQUE_KEY": {"columns": ["order_id"]}}
    sel = [rules["NOT_NULL_KEYS"], rules["UNIQUE_KEY"], rules["ROW_COUNT_MIN"]]
    _, _, res = run_engine_full(sel, {"`order_id` IS NULL": 50, "count(DISTINCT": 0}, overrides=ov, total=1000)
    by = {r.rule_id: r for r in res}
    assert by["NOT_NULL_KEYS"].score == 95.0 and by["NOT_NULL_KEYS"].passed is False   # 5% null
    assert by["UNIQUE_KEY"].score == 100.0 and by["UNIQUE_KEY"].passed is True
    assert by["ROW_COUNT_MIN"].score == 100.0
    assert {r.dimension for r in res} == {"completeness", "uniqueness"}


def test_failures_below_allowed_threshold_still_cost_score(rules):
    # NOT_EMPTY_STRING allows 5% blanks (passes) but the 3% still lowers the completeness score
    _, _, res = run_engine_full([rules["NOT_EMPTY_STRING"]], {"trim(": 30}, total=1000)
    r = [x for x in res if x.rule_id == "NOT_EMPTY_STRING"][0]
    assert r.passed is True and r.score == 97.0


def test_binary_checks_score_zero_or_hundred(rules):
    h = History(numeric={("", "row_count"): [1000.0]})
    _, _, res = run_engine_full([rules["ROW_COUNT_CHANGE"]], {}, history=h, total=100)
    assert [(r.score, r.passed) for r in res] == [(0.0, False)]
    _, _, res = run_engine_full([rules["ROW_COUNT_CHANGE"]], {}, history=h, total=990)
    assert [(r.score, r.passed) for r in res] == [(100.0, True)]


def test_no_score_without_baseline_or_history(rules):
    _, _, res = run_engine_full([rules["ROW_COUNT_CHANGE"], rules["SCHEMA_DRIFT"], rules["ROW_COUNT_ANOMALY"]], {})
    assert res == []   # nothing to compare against yet, so no pass/fail is claimed


def test_config_errors_and_empty_tables_do_not_score(rules):
    _, _, res = run_engine_full([rules["ACCEPTED_VALUES"]], {}, overrides={"ACCEPTED_VALUES": {"columns": ["email"]}})
    assert res == []
    _, _, res = run_engine_full([rules["NOT_NULL_KEYS"]], {}, total=0)
    assert res == []   # empty table: ROW_COUNT_MIN is the check that speaks, not vacuous 100s


def test_run_result_scorecard_in_memory(rules):
    now = CTX.run_ts
    mk = lambda pipe, tbl, dim, score: CheckResult("r", now, pipe, tbl, None, "X", dim, score, score == 100)
    rr = RunResult("r", check_results=[
        mk("p1", "t1", "validity", 100), mk("p1", "t1", "validity", 90),
        mk("p2", "t2", "validity", 50), mk("p1", "t1", "uniqueness", 100)],
        specs=load_scorecard_config())
    allv = {r.dimension: r for r in rr.scorecard().rows}
    assert allv["validity"].current == pytest.approx(80.0) and allv["validity"].checks == 3
    p1 = {r.dimension: r for r in rr.scorecard(pipeline="p1").rows}
    assert p1["validity"].current == 95.0
    assert rr.scorecard(table="t2").rows[4].current == 50.0
    assert rr.summary()["overall_score"] is not None


# ---- profiler ------------------------------------------------------------------------------------

from lakecheck import profiler as prof

PCOLS = [{"name": "order_id", "type": "bigint"}, {"name": "status", "type": "string"},
         {"name": "amount", "type": "decimal(10,2)"}, {"name": "note", "type": "string"},
         {"name": "created_at", "type": "timestamp"}, {"name": "flag", "type": "int"}]


def fake_agg(rows=1000, **over):
    base = {"rows": rows,
            "c0_n": rows, "c0_d": rows,                                     # unique key
            "c1_n": rows, "c1_d": 4, "c1_e": 0,                             # 4-value status
            "c2_n": rows, "c2_d": 900, "c2_min": 5.0, "c2_max": 105.0, "c2_avg": 50.0, "c2_sd": 20.0,
            "c3_n": 400, "c3_d": 380, "c3_e": 3,                            # 60% null free text
            "c4_n": rows, "c4_d": 800,
            "c5_n": rows, "c5_d": 2, "c5_min": 0.0, "c5_max": 1.0, "c5_avg": 0.4, "c5_sd": 0.5}
    base.update(over)
    return lambda exprs: base


def fake_values(col, n):
    return {"status": ["NEW", "PAID", "SHIPPED", "CANCELLED"], "flag": [0, 1]}.get(col, [])


def test_profile_stats_query_is_one_scan_with_typed_aggregates():
    ex = prof.build_stats_exprs(PCOLS)
    assert ex["rows"] == "count(*)" and "c2_min" in ex and "c1_e" in ex
    assert "c1_min" not in ex and "c3_sd" not in ex          # strings get no numeric stats
    assert "c4_d" in ex and "c4_min" not in ex               # timestamps: distinct only


def test_profile_suggestions():
    r = prof.profile("main.s.orders", PCOLS, fake_agg(), fake_values)
    ov = r.overrides()
    assert ov["UNIQUE_KEY"]["columns"] == ["order_id"]
    accepted = {i["columns"][0]: i["params"]["values"] for i in ov["ACCEPTED_VALUES"]}
    assert accepted == {"status": ["CANCELLED", "NEW", "PAID", "SHIPPED"], "flag": ["0", "1"]}
    rng = ov["IN_RANGE"]["params"]                           # single instance -> not a list
    assert (rng["min"], rng["max"]) == (0, 115)              # 5..105 widened 10%, floored at 0 for non-negative
    nn = ov["NOT_NULL_COLUMNS"]
    assert "note" not in nn["columns"] and {"order_id", "status", "amount", "created_at"} <= set(nn["columns"])
    assert nn["params"]["max_fail_pct"] == 0.5               # zero observed nulls + slack


def test_profile_null_allowance_tracks_observed_ratio():
    r = prof.profile("t", PCOLS, fake_agg(c1_n=995), fake_values)    # status 0.5% null
    groups = {i["params"]["max_fail_pct"]: set(i["columns"]) for i in r.overrides()["NOT_NULL_COLUMNS"]}
    assert groups[1.0] == {"status"} and "order_id" in groups[0.5]


def test_profile_outlier_clipping_and_rounding():
    opt = prof.ProfileOptions(remove_outliers=True, num_sigmas=2, range_margin=0)
    r = prof.profile("t", PCOLS, fake_agg(c2_min=-5000.0, c2_max=100000.0), fake_values, opt)
    p = r.overrides()["IN_RANGE"]["params"]
    assert (p["min"], p["max"]) == (10, 90)                  # mean 50 +/- 2*20, not the raw extremes


def test_profile_needs_enough_rows_and_skips_keys_and_constants():
    assert prof.profile("t", PCOLS, fake_agg(rows=50), fake_values).suggestions == []
    r = prof.profile("t", PCOLS, fake_agg(c2_min=7.0, c2_max=7.0), fake_values)
    assert "IN_RANGE" not in r.overrides()                   # constant column: no range
    assert all(s.columns != ["order_id"] or s.rule_id in ("UNIQUE_KEY", "NOT_NULL_COLUMNS") for s in r.suggestions)


def test_profile_non_unique_key_gets_no_unique_suggestion():
    r = prof.profile("t", PCOLS, fake_agg(c0_d=500), fake_values)
    assert "UNIQUE_KEY" not in r.overrides()


def test_profile_output_is_valid_pipeline_config_and_runs(rules, tmp_path):
    r = prof.profile("main.s.t", PCOLS, fake_agg(), fake_values)
    entry = r.to_pipeline_table(include_rules=["ROW_COUNT_MIN"])
    assert entry["table"] == "main.s.t" and "IN_RANGE" in entry["include_rules"] and "ROW_COUNT_MIN" in entry["include_rules"]
    json.dumps(entry)
    # the generated overrides must plan cleanly in the real engine, and be selectable as rules
    sel = select_rules(list(rules.values()), entry["include_rules"])
    cols = [{"name": c["name"], "type": c["type"]} for c in PCOLS]
    issues, _, _ = evaluate_table(CTX, "main.s.t", cols, sel, entry["overrides"], fake_query({"row_count": 1000}),
                                  History(), run_sql=lambda q: 0)
    assert [i for i in issues if i.issue_type == "CONFIG_ERROR"] == []
    out = tmp_path / "p.json"
    r.save(str(out))
    assert json.loads(out.read_text())["overrides"] == r.overrides()
    assert "UNIQUE_KEY" in r.explain()


# ---- filters, new checks, isolation, row-level planning (pure) -------------------------------------------

from lakecheck import rowlevel


def test_filter_wraps_condition_and_denominator_probe(rules):
    sql = checks.build_column_probe("not_null", "ship_date", {}, "status = 'SHIPPED'")
    assert sql == "count_if((`ship_date` IS NULL) AND (status = 'SHIPPED'))"
    with pytest.raises(ValueError, match="only supported for row-level"):
        checks.build_column_probe("freshness", "ts", {}, "x = 1")
    ov = {"NOT_NULL_COLUMNS": {"columns": ["email"], "filter": "amount > 0"}}
    _, _, res = run_engine_full([rules["NOT_NULL_COLUMNS"]],
                                {"count_if(amount > 0)": 400, "`email` IS NULL) AND": 40}, overrides=ov, total=1000)
    r = [x for x in res if x.rule_id == "NOT_NULL_COLUMNS"][0]
    assert r.score == 90.0                                     # 40 of the 400 filtered rows, not of 1000


def test_record_freshness_condition(rules):
    c = checks.row_condition("record_freshness", "event_ts", {"max_age_hours": 2})
    assert "unix_timestamp(current_timestamp())" in c and "> 7200.0" in c
    c = checks.row_condition("record_freshness", "event_ts", {"max_age_minutes": 30, "base_column": "ingest_ts"})
    assert "`ingest_ts`" in c and "> 1800.0" in c


def test_side_query_sql_builders():
    q = checks.build_side_query("aggregate_match", "`t`", "d = 1", None,
                                {"ref_table": "m.s.r", "agg": "sum", "column": "v", "group_by": ["day"],
                                 "rel_tolerance": 0.1}, 0)
    assert "FULL OUTER JOIN" in q and "a.g0 <=> b.g0" in q and "GROUP BY `day`" in q and "WHERE d = 1" in q
    assert "`m`.`s`.`r`" in q and "0.1 * abs(b.v)" in q
    o = checks.build_side_query("outliers_mad", "`t`", "", "x", {"k": 3.5}, 0)
    assert "percentile_approx" in o and "d.mad > 0" in o
    c = checks.build_side_query("custom_sql", "`t`", "d = 1", None, {"query": "SELECT count(*) FROM {table};"}, 0)
    assert c == "SELECT count(*) FROM (SELECT * FROM `t` WHERE d = 1) AS _lakecheck_t"
    for bad in ("DROP TABLE x", "SELECT 1; DROP TABLE x", "UPDATE t SET a=1"):
        with pytest.raises(ValueError, match="single SELECT"):
            checks.build_side_query("custom_sql", "`t`", "", None, {"query": bad}, 0)
    with pytest.raises(ValueError):
        checks.build_side_query("aggregate_match", "`t`", "", None, {"ref_table": "a.b.c", "agg": "sum"}, 0)  # sum needs a column


def test_bad_probe_is_isolated_from_the_scan(rules):
    def flaky(exprs):
        if any("no_such_col" in e for e in exprs.values()) and len(exprs) > 3:
            raise RuntimeError("[UNRESOLVED_COLUMN] cannot resolve no_such_col\nmore detail")
        if any("no_such_col" in e for e in exprs.values()):
            raise RuntimeError("[UNRESOLVED_COLUMN] cannot resolve no_such_col")
        return {a: (1000 if a == "row_count" else 0) for a in exprs}
    ov = {"SQL_EXPRESSION": [{"params": {"name": "bad", "expression": "no_such_col > 1"}},
                             {"params": {"name": "good", "expression": "amount >= 0"}}]}
    issues, _, results = evaluate_table(CTX, "main.s.t", COLS, [rules["SQL_EXPRESSION"], rules["ROW_COUNT_MIN"]], ov,
                                        flaky, History(), run_sql=lambda q: 0)
    assert [(i.rule_name, i.issue_type) for i in issues] == [("bad", "CONFIG_ERROR")]
    assert "UNRESOLVED_COLUMN" in issues[0].message and "\n" not in issues[0].message
    assert {r.rule_id for r in results} == {"SQL_EXPRESSION", "ROW_COUNT_MIN"}     # the good rules still scored


def test_side_query_failure_is_isolated(rules):
    def boom(q):
        raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: main.s.nope\nlong stack")
    ov = {"REFERENTIAL_INTEGRITY": {"columns": ["order_id"], "params": {"ref_table": "main.s.nope", "ref_column": "id"}}}
    issues, _, _ = evaluate_table(CTX, "main.s.t", COLS, [rules["REFERENTIAL_INTEGRITY"], rules["ROW_COUNT_MIN"]], ov,
                                  fake_query({"row_count": 10}), History(), run_sql=boom)
    assert [i.issue_type for i in issues] == ["EXECUTION_ERROR"] and "TABLE_OR_VIEW_NOT_FOUND" in issues[0].message


def test_param_columns_are_validated(rules):
    ov = {"AGGREGATE_MATCH": {"params": {"ref_table": "m.s.r", "group_by": ["ghost"]}}}
    issues, _, _ = run_engine_full([rules["AGGREGATE_MATCH"]], {}, overrides=ov)
    assert issues[0].issue_type == "CONFIG_ERROR" and "ghost" in issues[0].message


def test_row_level_planning(rules):
    plan = rowlevel.plan_row_conditions(
        [rules[i] for i in ("NOT_NULL_KEYS", "UNIQUE_KEY", "ROW_COUNT_MIN", "SQL_EXPRESSION", "SCHEMA_DRIFT")], COLS,
        {"UNIQUE_KEY": {"columns": ["order_id"]}, "SQL_EXPRESSION": {"params": {"expression": "amount >= 0"}}})
    assert {c.rule.rule_id for c in plan.conditions} == {"NOT_NULL_KEYS", "UNIQUE_KEY", "SQL_EXPRESSION"}
    assert {r for r, _ in plan.skipped} == {"ROW_COUNT_MIN", "SCHEMA_DRIFT"}
    uniq = next(c for c in plan.conditions if c.rule.rule_id == "UNIQUE_KEY")
    assert "OVER (PARTITION BY `order_id`)" in uniq.condition and "`order_id` IS NOT NULL" in uniq.condition
    sql = rowlevel.violations_sql(plan.conditions)
    assert sql.startswith("filter(array(CASE WHEN") and "named_struct('rule_id', 'NOT_NULL_KEYS'" in sql
    assert rowlevel.violations_sql([]).startswith("CAST(array() AS ARRAY<STRUCT<")


def test_row_level_config_problems_are_skipped_not_raised(rules):
    plan = rowlevel.plan_row_conditions([rules["COMPOSITE_UNIQUE"]], COLS,
                                        {"COMPOSITE_UNIQUE": {"columns": ["order_id", "ghost"]}})
    assert plan.conditions == [] and plan.skipped and "ghost" in plan.skipped[0][1]
    with pytest.raises(ValueError):
        rowlevel.split_columns_sql("x", "urgent")


def test_every_row_check_has_a_condition_or_special_case():
    assert rowlevel.ROW_CHECKS >= set(checks.CONDITIONS) and "unique" in rowlevel.ROW_CHECKS
    for name, fn in checks.CONDITIONS.items():          # each builds with generic params, no SQL syntax slips
        params = {"pattern": "x", "values": ["a"], "min": 0, "max": 1, "min_length": 1, "max_length": 2}
        assert isinstance(fn("`c`", params), str) and fn("`c`", params), name


# ---- config validation -------------------------------------------------------------------------------------

from lakecheck import config_validation as cv


def _cfg(**table):
    return {"pipelines": [{"pipeline_name": "p", "tables": [{"table": "main.s.t", **table}]}]}


def test_shipped_example_config_is_valid(rules):
    with open("examples/pipelines.json") as f:
        errors, warnings = cv.validate_pipeline_config(json.load(f), list(rules.values()))
    assert errors == [], errors


def test_typos_are_reported_with_suggestions(rules):
    cfg = {"pipelines": [{"pipeline_name": "p", "include_rule": ["NOT_NULL_KEYS"], "tables": [
        {"table": "main.s.t", "include_rules": ["NOT_NULL_KEYZ"], "include_tags": ["volumes"],
         "overrides": {"UNIQUE_KY": {"columns": ["id"]}}, "where": "x = 1"}]}]}
    errors, _ = cv.validate_pipeline_config(cfg, list(rules.values()))
    text = "\n".join(errors)
    assert "unknown key 'include_rule' (did you mean 'include_rules'?)" in text
    assert "unknown rule_id 'NOT_NULL_KEYZ' (did you mean 'NOT_NULL_KEYS'?)" in text
    assert "unknown tag 'volumes' (did you mean 'volume'?)" in text
    assert "unknown rule_id 'UNIQUE_KY' (did you mean 'UNIQUE_KEY'?)" in text
    assert "unknown key 'where'" in text
    assert len(errors) == 5                                   # everything at once, not just the first problem


def test_override_shape_errors(rules):
    R = list(rules.values())
    errors, _ = cv.validate_overrides({"FRESHNESS": {"columns": "updated_at"}}, R)
    assert "'columns' must be a list of strings" in errors[0]
    errors, _ = cv.validate_overrides({"NOT_NULL_COLUMNS": {"params": {"filter": "x=1", "columns": ["a"]}}}, R)
    assert len(errors) == 2 and all("move it up one level" in e for e in errors)
    errors, _ = cv.validate_overrides({"SQL_EXPRESSION": [{"params": {"expression": "a>0"}}, {"param": {}}]}, R)
    assert errors == [e for e in errors if "SQL_EXPRESSION[1]" in e] and "did you mean 'params'" in errors[0]
    assert cv.validate_overrides({"SQL_EXPRESSION": {"filter": 5}}, R)[0]
    assert cv.validate_overrides(None, R) == ([], []) and cv.validate_overrides({}, R) == ([], [])


def test_structure_and_duplicates(rules):
    R = list(rules.values())
    assert cv.validate_pipeline_config({}, R)[0] and cv.validate_pipeline_config({"pipelines": []}, R)[0]
    errors, _ = cv.validate_pipeline_config({"pipelines": [{"tables": []}]}, R)
    assert any("'pipeline_name' is required" in e for e in errors) and any("non-empty list" in e for e in errors)
    errors, _ = cv.validate_pipeline_config({"pipelines": [{"pipeline_name": "p", "tables": [
        {"table": "a.b.c"}, {"table": "a.b.c"}, {"table": "bad name; drop"}]}]}, R)
    assert any("duplicate" in e for e in errors) and any("Invalid table name" in e for e in errors)


def test_override_without_selection_warns(rules):
    cfg = _cfg(include_rules=["ROW_COUNT_MIN"], overrides={"UNIQUE_KEY": {"columns": ["id"]}})
    errors, warnings = cv.validate_pipeline_config(cfg, list(rules.values()))
    assert errors == [] and "never runs" in warnings[0]


def test_wildcard_selection_is_valid(rules):
    errors, warnings = cv.validate_pipeline_config(_cfg(include_rules=["*"], exclude_rules=["SCHEMA_DRIFT"]), list(rules.values()))
    assert errors == [] and warnings == []


def test_broadcast_hint_is_opt_in():
    base = {"ref_table": "m.s.r", "ref_column": "id"}
    off = checks.build_side_query("referential_integrity", "`t`", "", "k", base, 0)
    on = checks.build_side_query("referential_integrity", "`t`", "", "k", {**base, "broadcast_ref": True}, 0)
    assert "BROADCAST" not in off and "SELECT /*+ BROADCAST(b) */ count(*)" in on
