"""New checks, filters, scan isolation and row-level split(), executed on real Spark + Delta."""
from datetime import datetime, timedelta

import pytest

from lakecheck import LakeCheck

CAT, SCH = "spark_catalog", "dq_new"


@pytest.fixture(scope="module")
def dq(spark):
    spark.sql(f"DROP SCHEMA IF EXISTS {SCH} CASCADE")
    spark.sql(f"CREATE SCHEMA {SCH}")
    d = LakeCheck(spark, catalog=CAT, schema=SCH)
    d.sync_rules()
    return d


def table(spark, name, rows, schema):
    fq = f"{CAT}.{SCH}.{name}"
    spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite").saveAsTable(fq)
    return fq


def run(dq, t, rule_ids, overrides=None):
    return dq.run(tables=[t], rule_ids=rule_ids, overrides=overrides or {}, write_results=False)


def one(res, rule_id, column=None):
    got = [i for i in res.issues if i.rule_id == rule_id and i.column_name == column]
    assert len(got) == 1, [(i.rule_id, i.column_name, i.issue_type, i.message) for i in res.issues]
    return got[0]


# ---- filter ---------------------------------------------------------------------------------------

def test_filter_uses_its_own_denominator(spark, dq):
    rows = [(i, "SHIPPED" if i <= 50 else "NEW", None if (i <= 10 or i > 50) else "2026-01-01") for i in range(1, 101)]
    t = table(spark, "ship", rows, "id long, status string, ship_date string")
    res = run(dq, t, ["NOT_NULL_COLUMNS"],
              {"NOT_NULL_COLUMNS": {"columns": ["ship_date"], "filter": "status = 'SHIPPED'"}})
    i = one(res, "NOT_NULL_COLUMNS", "ship_date")
    assert (i.failed_count, i.total_count) == (10, 50)          # NEW rows with null ship_date are not counted
    r = [c for c in res.check_results if c.rule_id == "NOT_NULL_COLUMNS"][0]
    assert r.score == 80.0                                       # 10 of 50 filtered rows fail


def test_filter_on_unique(spark, dq):
    t = table(spark, "uf", [("a", 1), ("a", 1), ("b", 1), ("b", 2)], "grp string, k long")
    res = run(dq, t, ["UNIQUE_KEY"], {"UNIQUE_KEY": {"columns": ["k"], "filter": "grp = 'a'"}})
    i = one(res, "UNIQUE_KEY", "k")
    assert (i.failed_count, i.total_count) == (1, 2)
    res = run(dq, t, ["UNIQUE_KEY"], {"UNIQUE_KEY": {"columns": ["k"]}})
    assert one(res, "UNIQUE_KEY", "k").failed_count == 2


def test_filter_on_unsupported_check_is_a_config_error(spark, dq):
    t = table(spark, "uf2", [("a", 1)], "grp string, k long")
    res = run(dq, t, ["MEAN_BETWEEN"], {"MEAN_BETWEEN": {"columns": ["k"], "filter": "grp='a'", "params": {"min": 0, "max": 9}}})
    assert one(res, "MEAN_BETWEEN", "k").issue_type == "CONFIG_ERROR"


# ---- record freshness --------------------------------------------------------------------------------

def test_record_freshness_and_lag(spark, dq):
    now = datetime.now()
    rows = [(now - timedelta(hours=1), now - timedelta(minutes=1)) if i < 90 else
            (now - timedelta(hours=48), now - timedelta(hours=47)) for i in range(100)]
    t = table(spark, "fresh", rows, "event_ts timestamp, ingest_ts timestamp")
    res = run(dq, t, ["RECORD_FRESHNESS"], {"RECORD_FRESHNESS": {"columns": ["event_ts"], "params": {"max_age_hours": 24}}})
    i = one(res, "RECORD_FRESHNESS", "event_ts")
    assert (i.failed_count, i.total_count) == (10, 100) and i.issue_type == "RULE_BREACH"
    assert [c.dimension for c in res.check_results if c.rule_id == "RECORD_FRESHNESS"] == ["timeliness"]

    # lag between event and ingest: 90 rows lag 59 min (ok), 10 rows lag 1h (still ok at 60 min SLA)
    res = run(dq, t, ["RECORD_FRESHNESS"], {"RECORD_FRESHNESS": {
        "columns": ["event_ts"], "params": {"max_age_minutes": 30, "base_column": "ingest_ts"}}})
    assert one(res, "RECORD_FRESHNESS", "event_ts").failed_count == 100   # every row lags > 30 min


def test_base_column_must_exist(spark, dq):
    t = table(spark, "fresh2", [(datetime.now(),)], "event_ts timestamp")
    res = run(dq, t, ["RECORD_FRESHNESS"], {"RECORD_FRESHNESS": {"columns": ["event_ts"], "params": {"base_column": "nope"}}})
    i = one(res, "RECORD_FRESHNESS", "event_ts")
    assert i.issue_type == "CONFIG_ERROR" and "nope" in i.message


# ---- MAD outliers -------------------------------------------------------------------------------------

def test_mad_outliers(spark, dq):
    t = table(spark, "out", [(float(i), 5.0) for i in range(1, 101)] + [(1_000_000.0, 5.0)] * 3, "x double, y double")
    res = run(dq, t, ["NO_OUTLIERS_MAD"], {"NO_OUTLIERS_MAD": {"columns": ["x", "y"]}})
    i = one(res, "NO_OUTLIERS_MAD", "x")
    assert (i.failed_count, i.total_count) == (3, 103)
    assert not [x for x in res.issues if x.column_name == "y"]    # zero MAD -> no outliers, no crash


# ---- aggregate match -------------------------------------------------------------------------------------

def test_aggregate_match_grouped(spark, dq):
    a = table(spark, "agg_a", [("d1", 1.0)] * 10 + [("d2", 1.0)] * 10 + [("d3", 1.0)] * 5, "day string, v double")
    r = table(spark, "agg_r", [("d1", 1.0)] * 10 + [("d2", 1.0)] * 9 + [("d4", 1.0)] * 5, "day string, v double")
    base = {"ref_table": r, "agg": "count", "group_by": ["day"]}
    res = run(dq, a, ["AGGREGATE_MATCH"], {"AGGREGATE_MATCH": {"params": base}})
    i = one(res, "AGGREGATE_MATCH")
    assert i.observed_value == 3 and "3 group(s) differ" in i.message          # d2 differs, d3 and d4 missing a side
    res = run(dq, a, ["AGGREGATE_MATCH"], {"AGGREGATE_MATCH": {"params": {**base, "rel_tolerance": 0.15}}})
    assert one(res, "AGGREGATE_MATCH").observed_value == 2                        # d2 now within tolerance
    res = run(dq, a, ["AGGREGATE_MATCH"], {"AGGREGATE_MATCH": {"params": {"ref_table": r, "agg": "count"}}})
    assert one(res, "AGGREGATE_MATCH").observed_value == 1                        # 25 vs 24 rows, ungrouped
    res = run(dq, a, ["AGGREGATE_MATCH"], {"AGGREGATE_MATCH": {"params": {"ref_table": r, "agg": "count", "abs_tolerance": 1}}})
    assert not res.issues
    res = run(dq, a, ["AGGREGATE_MATCH"], {"AGGREGATE_MATCH": {"params": {"ref_table": r, "agg": "sum", "column": "v", "abs_tolerance": 1}}})
    assert not res.issues


def test_aggregate_match_bad_column_is_config_error(spark, dq):
    a = table(spark, "agg_b", [("d1", 1.0)], "day string, v double")
    res = run(dq, a, ["AGGREGATE_MATCH"], {"AGGREGATE_MATCH": {"params": {"ref_table": a, "group_by": ["ghost"]}}})
    assert one(res, "AGGREGATE_MATCH").issue_type == "CONFIG_ERROR"


# ---- custom sql -----------------------------------------------------------------------------------------------

def test_custom_sql(spark, dq):
    t = table(spark, "csql", [(1.0,), (-1.0,), (-2.0,)], "v double")
    res = run(dq, t, ["CUSTOM_SQL"], {"CUSTOM_SQL": {"params": {
        "name": "no negatives", "query": "SELECT count(*) FROM {table} WHERE v < 0", "min": 0, "max": 0}}})
    i = one(res, "CUSTOM_SQL")
    assert i.observed_value == 2 and i.rule_name == "no negatives"
    for bad in ("DROP TABLE x", "SELECT 1; SELECT 2", "INSERT INTO x VALUES (1)"):
        res = run(dq, t, ["CUSTOM_SQL"], {"CUSTOM_SQL": {"params": {"query": bad, "min": 0}}})
        assert one(res, "CUSTOM_SQL").issue_type == "CONFIG_ERROR", bad


# ---- scan isolation ---------------------------------------------------------------------------------------------

def test_one_bad_expression_does_not_fail_the_table(spark, dq):
    t = table(spark, "iso", [(1.0,), (-1.0,)], "v double")
    res = run(dq, t, ["SQL_EXPRESSION", "ROW_COUNT_MIN"], {"SQL_EXPRESSION": [
        {"params": {"name": "bad", "expression": "no_such_col > 1"}},
        {"params": {"name": "good", "expression": "v >= 0"}}]})
    by = {i.rule_name: i for i in res.issues}
    assert by["bad"].issue_type == "CONFIG_ERROR" and "SQL error" in by["bad"].message
    assert by["good"].issue_type == "RULE_BREACH" and by["good"].failed_count == 1
    assert not [i for i in res.issues if i.issue_type == "EXECUTION_ERROR"]
    assert any(c.rule_id == "ROW_COUNT_MIN" and c.passed for c in res.check_results)


# ---- row-level split -------------------------------------------------------------------------------------------------

ROWS = [(1, "a@x.com", 10.0, "NEW"), (2, "bad", 10.0, "NEW"), (3, "c@x.com", -5.0, "NEW"),
        (4, "d@x.com", 10.0, "NEW"), (4, "e@x.com", 10.0, "NEW"), (None, "f@x.com", 10.0, "NEW")]
SPLIT_RULES = ["EMAIL_FORMAT", "NON_NEGATIVE_AMOUNTS", "NOT_NULL_KEYS", "UNIQUE_KEY", "ROW_COUNT_MIN"]
SPLIT_OV = {"UNIQUE_KEY": {"columns": ["id"]}}


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_split_good_and_bad_rows(spark, dq, ansi):
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    try:
        df = spark.createDataFrame(ROWS, "id long, email string, amount double, status string")
        valid, invalid = dq.split(df, rule_ids=SPLIT_RULES, overrides=SPLIT_OV)   # ROW_COUNT_MIN is table-level: skipped
        v = {r.id: r for r in valid.collect()}
        bad = invalid.collect()
        assert set(v) == {1, 2}
        assert len(bad) == 4
        assert [w.rule_id for w in v[2]._lakecheck_warnings] == ["EMAIL_FORMAT"]    # medium: warning, stays valid
        assert v[1]._lakecheck_warnings == []
        errs = {(r.id, r.email): [e.rule_id for e in r._lakecheck_errors] for r in bad}
        assert errs[(3, "c@x.com")] == ["NON_NEGATIVE_AMOUNTS"]
        assert errs[(4, "d@x.com")] == ["UNIQUE_KEY"] and errs[(4, "e@x.com")] == ["UNIQUE_KEY"]
        assert errs[(None, "f@x.com")] == ["NOT_NULL_KEYS"]                    # NULL id is not a duplicate
        e = [x for r in bad for x in r._lakecheck_errors if x.rule_id == "NON_NEGATIVE_AMOUNTS"][0]
        assert (e.column, e.severity, e.dimension) == ("amount", "high", "validity")
        assert "_lakecheck_errors" not in valid.columns and "_lakecheck_warnings" not in invalid.columns
        assert valid.count() + invalid.count() == len(ROWS)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "false")


def test_split_fail_on_threshold_and_filter(spark, dq):
    df = spark.createDataFrame(ROWS, "id long, email string, amount double, status string")
    valid, invalid = dq.split(df, rule_ids=["EMAIL_FORMAT"], fail_on="medium")
    assert [r.id for r in invalid.collect()] == [2] and valid.count() == 5
    rows = [(1, "SHIPPED", None), (2, "NEW", None), (3, "SHIPPED", "d")]
    d2 = spark.createDataFrame(rows, "id long, status string, ship_date string")
    valid, invalid = dq.split(d2, rule_ids=["NOT_NULL_COLUMNS"], fail_on="low", overrides={
        "NOT_NULL_COLUMNS": {"columns": ["ship_date"], "filter": "status = 'SHIPPED'"}})
    assert [r.id for r in invalid.collect()] == [1]


def test_split_uses_pipeline_config_and_sql_expression(spark, dq):
    dq.register_pipeline("quarantine", "spark_catalog.dq_new.anything", include_rules=["SQL_EXPRESSION", "COMPOSITE_UNIQUE"],
                         overrides={"SQL_EXPRESSION": {"params": {"name": "amount ok", "expression": "amount >= 0"}},
                                    "COMPOSITE_UNIQUE": {"columns": ["id", "email"]}})
    df = spark.createDataFrame(ROWS + [(1, "a@x.com", 10.0, "NEW")], "id long, email string, amount double, status string")
    valid, invalid = dq.split(df, pipeline="quarantine", table="spark_catalog.dq_new.anything", fail_on="low")
    got = sorted((r.id, [e.rule_id for e in r._lakecheck_errors]) for r in invalid.collect() if r.id is not None)
    assert got == [(1, ["COMPOSITE_UNIQUE"]), (1, ["COMPOSITE_UNIQUE"]), (3, ["SQL_EXPRESSION"])]


def test_split_requires_an_explicit_rule_choice(spark, dq):
    df = spark.createDataFrame(ROWS, "id long, email string, amount double, status string")
    with pytest.raises(ValueError, match="Choose rules explicitly"):
        dq.split(df)
