"""Full LakeCheck flow on local Spark + Delta: sync, run, persist, history/anomalies, scorecard, profiler."""
import json

import pytest

from lakecheck import LakeCheck

CAT, SCH = "spark_catalog", "dq_flow"
T = f"{CAT}.{SCH}.events"


@pytest.fixture(scope="module")
def dq(spark):
    spark.sql(f"DROP SCHEMA IF EXISTS {SCH} CASCADE")
    spark.sql(f"CREATE SCHEMA {SCH}")
    rows = [(i, "A" if i % 2 else "B", float(i), f"u{i}@x.com") for i in range(1, 201)]
    spark.createDataFrame(rows, "event_id long, kind string, amount double, email string") \
        .write.format("delta").mode("overwrite").saveAsTable(T)
    d = LakeCheck(spark, catalog=CAT, schema=SCH)
    d.sync_rules()
    return d


def count(spark, name):
    return spark.sql(f"SELECT count(*) FROM {CAT}.{SCH}.{name}").first()[0]


def test_sync_rules_is_idempotent(spark, dq):
    n = count(spark, "lakecheck_rules")
    assert n >= 55
    dq.sync_rules()
    assert count(spark, "lakecheck_rules") == n
    assert spark.sql(f"SELECT count(*) FROM {CAT}.{SCH}.lakecheck_rules WHERE dimension IS NULL").first()[0] == 0
    # rules round-trip through the table
    ids = {r.rule_id for r in dq.store.load_rules()}
    assert {"NOT_NULL_KEYS", "REFERENTIAL_INTEGRITY", "FRESHNESS_AUTO"} <= ids


def test_pipeline_run_persists_everything(spark, dq, tmp_path):
    cfg = tmp_path / "p.json"
    cfg.write_text(json.dumps({"pipelines": [{"pipeline_name": "events_daily", "include_rules": ["*"],
        "tables": [{"table": T, "where_clause": "event_id <= 100",
                    "overrides": {"UNIQUE_KEY": {"columns": ["event_id"]},
                                  "ROW_COUNT_MIN": {"params": {"min_rows": 150}}}}]}]}))
    assert dq.sync_pipelines(str(cfg)) == 1
    assert dq.sync_pipelines(str(cfg)) == 1 and count(spark, "lakecheck_pipeline_config") == 1  # upsert, not append

    res = dq.run(pipeline="events_daily")
    by = {i.rule_id: i for i in res.issues}
    assert by["ROW_COUNT_MIN"].total_count == 100          # where_clause was applied
    assert "UNIQUE_KEY" not in by
    assert not [i for i in res.issues if i.issue_type in ("EXECUTION_ERROR", "CONFIG_ERROR")]

    assert count(spark, "lakecheck_issues") == len(res.issues)
    assert count(spark, "lakecheck_check_results") == len(res.check_results) > 0
    assert count(spark, "lakecheck_metrics") > 0 and count(spark, "lakecheck_scorecard") == 7   # 6 dimensions + OVERALL

    stored = dq.scorecard(pipeline="events_daily")
    live = res.scorecard(pipeline="events_daily")
    assert stored.overall == live.overall
    assert [(r.dimension, r.current) for r in stored.rows] == [(r.dimension, r.current) for r in live.rows]
    assert spark.sql(f"SELECT count(*) FROM {CAT}.{SCH}.lakecheck_scorecard WHERE dimension='OVERALL'").first()[0] == 1


def test_history_drives_anomalies_and_schema_drift(spark, dq):
    """Seed 8 prior days of metrics: a normal row count, then today's count collapses -> ANOMALY."""
    m = f"{CAT}.{SCH}.lakecheck_metrics"
    sig = json.dumps({"event_id": "bigint", "kind": "string", "amount": "double", "gone_col": "string"})
    for k in range(1, 9):
        spark.sql(f"""INSERT INTO {m} VALUES ('h{k}', current_timestamp() - INTERVAL {k} DAYS,
                      date_sub(current_date(), {k}), '{T}', '', 'row_count', {1000 + k % 3}, NULL)""")
        spark.sql(f"""INSERT INTO {m} VALUES ('h{k}', current_timestamp() - INTERVAL {k} DAYS,
                      date_sub(current_date(), {k}), '{T}', 'email', 'null_pct', {0.1 * (k % 2)}, NULL)""")
    spark.sql(f"""INSERT INTO {m} VALUES ('h1', current_timestamp() - INTERVAL 1 DAYS,
                  date_sub(current_date(), 1), '{T}', '', 'schema_signature', NULL, '{sig}')""")

    res = dq.run(tables=[T], rule_ids=["ROW_COUNT_ANOMALY", "ROW_COUNT_CHANGE", "NULL_PCT_ANOMALY", "SCHEMA_DRIFT"],
                 write_results=False)
    kinds = {(i.rule_id, i.column_name): i for i in res.issues}
    assert kinds[("ROW_COUNT_ANOMALY", None)].issue_type == "ANOMALY"
    assert kinds[("ROW_COUNT_CHANGE", None)].issue_type == "ANOMALY"
    assert "removed=['gone_col']" in kinds[("SCHEMA_DRIFT", None)].message
    assert "added=['email']" in kinds[("SCHEMA_DRIFT", None)].message


def test_one_broken_table_does_not_stop_the_run(spark, dq):
    res = dq.run(tables=[f"{CAT}.{SCH}.missing_table", T], rule_ids=["ROW_COUNT_MIN"], write_results=False)
    errs = [i for i in res.issues if i.issue_type == "EXECUTION_ERROR"]
    assert len(errs) == 1 and errs[0].table_name.endswith("missing_table")
    assert any(r.table_name == T for r in res.check_results)


def test_side_query_against_missing_reference_table(spark, dq):
    res = dq.run(tables=[T], rule_ids=["REFERENTIAL_INTEGRITY"], write_results=False,
                 overrides={"REFERENTIAL_INTEGRITY": {"columns": ["event_id"],
                            "params": {"ref_table": f"{CAT}.{SCH}.nope", "ref_column": "id"}}})
    # must be reported against the rule, not crash the whole table
    assert [i.issue_type for i in res.issues] in (["CONFIG_ERROR"], ["EXECUTION_ERROR"])


def test_profiler_on_real_table(spark, dq):
    r = dq.profile(T, sample_fraction=1.0, limit=100000)
    ov = r.overrides()
    assert r.sampled_rows == 200
    assert ov["UNIQUE_KEY"]["columns"] == ["event_id"]
    assert ov["ACCEPTED_VALUES"]["params"]["values"] == ["A", "B"]
    assert (ov["IN_RANGE"]["params"]["min"], ov["IN_RANGE"]["params"]["max"]) == (0, 219.9)
    assert not [v for v in spark.sql("SHOW VIEWS").collect() if v.viewName.startswith("_lakecheck_profile")]  # cleaned up

    dq.register_profile(r, pipeline="events_profiled")
    res = dq.run(pipeline="events_profiled", write_results=False)
    assert not [i for i in res.issues if i.issue_type in ("CONFIG_ERROR", "EXECUTION_ERROR")]
    assert not [i for i in res.issues if i.rule_id in ("UNIQUE_KEY", "ACCEPTED_VALUES", "IN_RANGE", "NOT_NULL_COLUMNS")]
