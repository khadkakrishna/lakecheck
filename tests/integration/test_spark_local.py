"""Runs the real LakeCheck class on local Spark + Delta with deliberately dirty data."""
from datetime import datetime, timedelta

import pytest

from lakecheck import LakeCheck

CAT, SCH = "spark_catalog", "dq_it"
T = f"{CAT}.{SCH}.orders"
REF = f"{CAT}.{SCH}.customers"


@pytest.fixture(scope="module")
def data(spark):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCH}")
    now = datetime.now()
    rows = []
    for i in range(1, 201):
        rows.append((
            None if i == 5 else (i if i != 7 else 6),            # order_id: 1 null, 1 duplicate (7 -> 6)
            "NEW" if i % 3 else ("PAID" if i % 2 else "WEIRD"),   # status: some outside the allowed set
            -5.0 if i in (10, 11) else float(i),                  # amount: 2 negatives
            "bad-email" if i <= 4 else f"u{i}@x.com",             # email: 4 invalid
            now - timedelta(hours=100 if i == 1 else 1),         # updated_at: stale max? no, newest is fresh
            float("nan") if i == 3 else 1.5,                      # ratio: one NaN
            "N/A" if i in (8, 9, 10) else "ok",                    # placeholder nulls: 1.5% > 1% allowance
            "my ssn 123-45-6789" if i == 9 else "fine",           # PII in note
            i % 5 + 1,                                            # customer_id (1..5)
            95.0 if i != 12 else 195.0,                           # pct: one > 100
        ))
    df = spark.createDataFrame(rows, "order_id long, status string, amount double, email string, "
                                     "updated_at timestamp, ratio double, name string, note string, "
                                     "customer_id long, discount_pct double")
    df.write.format("delta").mode("overwrite").saveAsTable(T)
    spark.createDataFrame([(i,) for i in range(1, 5)], "customer_id long") \
        .write.format("delta").mode("overwrite").saveAsTable(REF)   # customer 5 is an orphan
    return T


OVERRIDES = {
    "UNIQUE_KEY": {"columns": ["order_id"]},
    "FRESHNESS": {"columns": ["updated_at"], "params": {"max_age_hours": 6}},
    "ACCEPTED_VALUES": {"columns": ["status"], "params": {"values": ["NEW", "PAID"]}},
    "IN_RANGE": {"columns": ["amount"], "params": {"min": 0, "max": 1000}},
    "NOT_NULL_COLUMNS": {"columns": ["order_id", "status"]},
    "POSITIVE_VALUES": {"columns": ["amount"]},
    "STRING_LENGTH": {"columns": ["email"], "params": {"max_length": 50}},
    "REFERENTIAL_INTEGRITY": {"columns": ["customer_id"],
                              "params": {"ref_table": REF, "ref_column": "customer_id"}},
    "COMPOSITE_UNIQUE": {"columns": ["order_id", "ratio"]},
    "NOT_CONSTANT": {"columns": ["status"]},
    "DISTINCT_COUNT_BETWEEN": {"columns": ["status"], "params": {"min_distinct": 1, "max_distinct": 10}},
    "MEAN_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 50}},
    "STDDEV_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 1000}},
    "SUM_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 1e9}},
    "MIN_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 10}},
    "MAX_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 10000}},
    "MEDIAN_BETWEEN": {"columns": ["amount"], "params": {"min": 0, "max": 10000}},
    "MEAN_ANOMALY": {"columns": ["amount"]},
    "DISTINCT_COUNT_ANOMALY": {"columns": ["status"]},
    "SQL_EXPRESSION": [{"params": {"name": "amount sane", "expression": "amount >= 0"}}],
    "AGGREGATE_EXPRESSION": {"params": {"name": "avg amount", "expression": "avg(amount)", "min": 0, "max": 1000}},
    "ROW_COUNT_MAX": {"params": {"max_rows": 1000}},
    "ROW_COUNT_MATCH": {"params": {"ref_table": REF}},
    "REQUIRED_COLUMNS": {"columns": ["order_id", "ghost"]},
    "COLUMN_COUNT_BETWEEN": {"params": {"min": 1, "max": 50}},
}


@pytest.mark.parametrize("ansi", ["false", "true"])
def test_all_default_rules_execute_on_real_spark(spark, data, ansi):
    """Every rule's SQL must be valid on Spark, with ANSI mode off (classic) and on (serverless / DBR 17+)."""
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    try:
        dq = LakeCheck(spark, catalog=CAT, schema=SCH)
        dq.sync_rules()
        res = dq.run(tables=[data], overrides=OVERRIDES, write_results=False)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", "false")

    broken = [(i.rule_id, i.column_name, i.issue_type, i.message) for i in res.issues
              if i.issue_type in ("EXECUTION_ERROR", "CONFIG_ERROR")]
    # ghost column in REQUIRED_COLUMNS is a breach, not a config error; nothing else may fail to run
    assert broken == [], broken

    got = {(i.rule_id, i.column_name) for i in res.issues}
    expected = {
        ("NOT_NULL_KEYS", "order_id"), ("NOT_NULL_COLUMNS", "order_id"), ("UNIQUE_KEY", "order_id"),
        ("ACCEPTED_VALUES", "status"), ("IN_RANGE", "amount"), ("NON_NEGATIVE_AMOUNTS", "amount"),
        ("POSITIVE_VALUES", "amount"), ("EMAIL_FORMAT", "email"), ("NO_NAN_INF", "ratio"),
        ("PLACEHOLDER_NULLS", "name"), ("PII_SSN_IN_TEXT", "note"), ("PERCENTAGE_RANGE", "discount_pct"),
        ("REFERENTIAL_INTEGRITY", "customer_id"), ("COMPOSITE_UNIQUE", None), ("SQL_EXPRESSION", None),
        ("REQUIRED_COLUMNS", None), ("MIN_BETWEEN", "amount"),
    }
    assert expected <= got, sorted(expected - got, key=str)

    by = {(i.rule_id, i.column_name): i for i in res.issues}
    assert by[("NOT_NULL_COLUMNS", "order_id")].failed_count == 1
    assert by[("UNIQUE_KEY", "order_id")].failed_count == 1
    assert by[("NON_NEGATIVE_AMOUNTS", "amount")].failed_count == 2
    assert by[("EMAIL_FORMAT", "email")].failed_count == 4
    assert by[("PLACEHOLDER_NULLS", "name")].failed_count == 3
    assert by[("PII_SSN_IN_TEXT", "note")].failed_count == 1
    assert by[("REFERENTIAL_INTEGRITY", "customer_id")].failed_count == 40   # customer 5: every 5th row of 200
    assert by[("PERCENTAGE_RANGE", "discount_pct")].failed_count == 1

    sc = res.scorecard()
    assert sc.overall is not None and 0 <= sc.overall <= 100
