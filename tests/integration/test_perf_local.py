"""Parallel runs, batched history, single-commit scorecards and config validation on real Spark + Delta."""
import json

import pytest

from lakecheck import LakeCheck
from lakecheck import store as store_mod

CAT, SCH = "spark_catalog", "dq_perf"


@pytest.fixture(scope="module")
def dq(spark):
    spark.sql(f"DROP SCHEMA IF EXISTS {SCH} CASCADE")
    spark.sql(f"CREATE SCHEMA {SCH}")
    for i in range(6):   # tables with different amounts of bad data, so a mix-up between threads would show
        rows = [(n, None if n <= i else "x", float(-1 if n <= i * 2 else n)) for n in range(1, 101)]
        spark.createDataFrame(rows, "id long, name string, amount double") \
            .write.format("delta").mode("overwrite").saveAsTable(f"{CAT}.{SCH}.t{i}")
    d = LakeCheck(spark, catalog=CAT, schema=SCH)
    d.sync_rules()
    return d


TABLES = [f"{CAT}.{SCH}.t{i}" for i in range(6)]
RULES = ["NON_NEGATIVE_AMOUNTS", "NOT_NULL_COLUMNS", "ROW_COUNT_MIN", "SCHEMA_DRIFT"]
OV = {"NOT_NULL_COLUMNS": {"columns": ["name"]}}


def fingerprint(res):
    issues = sorted((i.table_name, i.rule_id, i.column_name, i.issue_type, i.failed_count, i.total_count) for i in res.issues)
    scores = sorted((r.table_name, r.rule_id, r.column_name, r.score) for r in res.check_results)
    return issues, scores


def test_parallel_and_sequential_runs_are_identical(dq):
    seq = dq.run(tables=TABLES, rule_ids=RULES, overrides=OV, write_results=False, max_parallelism=1)
    par = dq.run(tables=TABLES, rule_ids=RULES, overrides=OV, write_results=False, max_parallelism=4)
    assert fingerprint(seq) == fingerprint(par)
    assert seq.tables_checked == par.tables_checked == TABLES          # input order kept
    by = {(i.table_name, i.rule_id): i.failed_count for i in par.issues}
    assert by[(TABLES[3], "NON_NEGATIVE_AMOUNTS")] == 6                  # each table got its own data, no cross-talk
    assert by[(TABLES[5], "NOT_NULL_COLUMNS")] == 5


def test_a_broken_table_in_a_parallel_run_is_isolated(dq):
    res = dq.run(tables=[TABLES[0], f"{CAT}.{SCH}.nope", TABLES[1]], rule_ids=["ROW_COUNT_MIN"],
                 write_results=False, max_parallelism=4)
    assert [i.issue_type for i in res.issues] == ["EXECUTION_ERROR"] and res.issues[0].table_name.endswith("nope")
    assert {r.table_name for r in res.check_results} == {TABLES[0], TABLES[1]}


def test_history_is_loaded_with_one_query(spark, dq, monkeypatch):
    calls = {"many": 0, "one": 0}
    many, one = store_mod.Store.load_histories, store_mod.Store.load_history
    monkeypatch.setattr(store_mod.Store, "load_histories",
                        lambda self, *a, **k: (calls.__setitem__("many", calls["many"] + 1), many(self, *a, **k))[1])
    monkeypatch.setattr(store_mod.Store, "load_history",
                        lambda self, *a, **k: (calls.__setitem__("one", calls["one"] + 1), one(self, *a, **k))[1])
    dq.run(tables=TABLES, rule_ids=["ROW_COUNT_MIN"], write_results=False)
    assert calls == {"many": 1, "one": 0}


def test_batched_history_keeps_tables_apart(spark, dq):
    m = f"{CAT}.{SCH}.lakecheck_metrics"
    for t, base in ((TABLES[0], 100), (TABLES[1], 5000)):
        for k in range(1, 4):
            spark.sql(f"""INSERT INTO {m} VALUES ('h{k}', current_timestamp() - INTERVAL {k} DAYS,
                          date_sub(current_date(), {k}), '{t}', '', 'row_count', {base + k}, NULL)""")
    h = dq.store.load_histories([TABLES[0], TABLES[1], TABLES[2]])
    assert h[TABLES[0]].numeric[("", "row_count")] == [103.0, 102.0, 101.0]   # oldest first
    assert h[TABLES[1]].numeric[("", "row_count")] == [5003.0, 5002.0, 5001.0]
    assert h[TABLES[2]].numeric == {} and h[TABLES[2]].schema_signature is None
    assert dq.store.load_histories([]) == {}


def test_scorecards_are_written_in_one_commit(spark, dq, tmp_path):
    cfg = tmp_path / "p.json"
    cfg.write_text(json.dumps({"pipelines": [
        {"pipeline_name": "pa", "include_rules": ["ROW_COUNT_MIN"], "tables": [{"table": TABLES[0]}]},
        {"pipeline_name": "pb", "include_rules": ["NON_NEGATIVE_AMOUNTS"], "tables": [{"table": TABLES[1]}]}]}))
    dq.sync_pipelines(str(cfg))
    sc = f"{CAT}.{SCH}.lakecheck_scorecard"
    before = spark.sql(f"DESCRIBE HISTORY {sc}").count() if spark.catalog.tableExists(sc) else 0
    res = dq.run()                                            # every enabled pipeline
    after = spark.sql(f"DESCRIBE HISTORY {sc}").count()
    assert after - before == 1                                # pa + pb + ALL in a single commit
    names = {r.pipeline_name for r in spark.table(sc).where(f"run_id = '{res.run_id}'").collect()}
    assert names == {"pa", "pb", "ALL"}
    assert spark.table(sc).where(f"run_id = '{res.run_id}'").count() == 3 * 7


def test_invalid_config_is_rejected_and_writes_nothing(spark, dq, tmp_path):
    before = spark.table(f"{CAT}.{SCH}.lakecheck_pipeline_config").count()
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"pipelines": [{"pipeline_name": "oops", "include_rule": ["ROW_COUNT_MIN"],
        "tables": [{"table": TABLES[0], "overrides": {"UNIQUE_KY": {"columns": ["id"]}}}]}]}))
    with pytest.raises(ValueError) as e:
        dq.sync_pipelines(str(bad))
    msg = str(e.value)
    assert "2 problem(s)" in msg and "did you mean 'include_rules'" in msg and "did you mean 'UNIQUE_KEY'" in msg
    assert spark.table(f"{CAT}.{SCH}.lakecheck_pipeline_config").count() == before
    with pytest.raises(ValueError, match="unknown rule_id"):
        dq.register_pipeline("oops", TABLES[0], include_rules=["NOPE"])
    with pytest.raises(ValueError, match="move it up one level"):
        dq.run(tables=[TABLES[0]], rule_ids=["NOT_NULL_COLUMNS"],
               overrides={"NOT_NULL_COLUMNS": {"params": {"columns": ["name"]}}})


def test_broadcast_hint_runs_and_matches(spark, dq):
    spark.createDataFrame([(i,) for i in range(1, 50)], "id long") \
        .write.format("delta").mode("overwrite").saveAsTable(f"{CAT}.{SCH}.ref")
    def run(extra):
        ov = {"REFERENTIAL_INTEGRITY": {"columns": ["id"], "params": {"ref_table": f"{CAT}.{SCH}.ref", "ref_column": "id", **extra}}}
        res = dq.run(tables=[TABLES[0]], rule_ids=["REFERENTIAL_INTEGRITY"], overrides=ov, write_results=False)
        return [(i.failed_count, i.issue_type) for i in res.issues]
    assert run({}) == run({"broadcast_ref": True}) == [(51, "RULE_BREACH")]     # ids 50..100 are orphans
