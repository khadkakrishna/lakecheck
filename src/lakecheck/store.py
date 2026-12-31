"""Delta tables used by the framework + all Spark reads/writes."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from .checks import quote_ident, sql_literal
from .engine import CheckResult, History, Issue, Metric
from .rules import Rule


@dataclass(frozen=True)
class Tables:
    catalog: str
    schema: str

    def fq(self, name: str) -> str:
        return f"{quote_ident(self.catalog)}.{quote_ident(self.schema)}.{quote_ident(name)}"

    @property
    def rules(self) -> str: return self.fq("lakecheck_rules")
    @property
    def pipelines(self) -> str: return self.fq("lakecheck_pipeline_config")
    @property
    def metrics(self) -> str: return self.fq("lakecheck_metrics")
    @property
    def issues(self) -> str: return self.fq("lakecheck_issues")
    @property
    def check_results(self) -> str: return self.fq("lakecheck_check_results")
    @property
    def scorecard(self) -> str: return self.fq("lakecheck_scorecard")


_DDL = {
    "rules": """CREATE TABLE IF NOT EXISTS {t} (
        rule_id STRING, name STRING, description STRING, scope STRING, check_type STRING,
        severity STRING, dimension STRING, tags ARRAY<STRING>, applies_to STRING, params STRING,
        enabled BOOLEAN, updated_at TIMESTAMP)
        USING DELTA
        COMMENT 'Data quality rule catalogue (source of truth: rules JSON)'""",
    "pipelines": """CREATE TABLE IF NOT EXISTS {t} (
        pipeline_name STRING, table_name STRING, include_rules ARRAY<STRING>,
        exclude_rules ARRAY<STRING>, include_tags ARRAY<STRING>, overrides STRING,
        where_clause STRING, enabled BOOLEAN, updated_at TIMESTAMP)
        USING DELTA
        COMMENT 'Which tables/rules each pipeline runs'""",
    "metrics": """CREATE TABLE IF NOT EXISTS {t} (
        run_id STRING, run_ts TIMESTAMP, run_date DATE, table_name STRING, column_name STRING,
        metric STRING, value DOUBLE, value_str STRING)
        USING DELTA PARTITIONED BY (run_date)
        COMMENT 'Per-run profile metrics; history for anomaly detection'""",
    "issues": """CREATE TABLE IF NOT EXISTS {t} (
        run_id STRING, run_ts TIMESTAMP, run_date DATE, pipeline_name STRING, table_name STRING,
        column_name STRING, rule_id STRING, rule_name STRING, check_type STRING,
        issue_type STRING, severity STRING, observed_value DOUBLE, expected STRING,
        failed_count BIGINT, total_count BIGINT, message STRING, dimension STRING)
        USING DELTA PARTITIONED BY (run_date)
        COMMENT 'Rule breaches and anomalies found by the DQ framework'""",
    "check_results": """CREATE TABLE IF NOT EXISTS {t} (
        run_id STRING, run_ts TIMESTAMP, run_date DATE, pipeline_name STRING, table_name STRING,
        column_name STRING, rule_id STRING, dimension STRING, score DOUBLE, passed BOOLEAN)
        USING DELTA PARTITIONED BY (run_date)
        COMMENT 'Every evaluated check (pass or fail) with a 0-100 quality score; feeds the scorecard'""",
    "scorecard": """CREATE TABLE IF NOT EXISTS {t} (
        run_id STRING, run_ts TIMESTAMP, run_date DATE, pipeline_name STRING, dimension STRING,
        metric STRING, weight DOUBLE, target STRING, current_pct DOUBLE, score DOUBLE,
        target_met BOOLEAN, checks_evaluated BIGINT)
        USING DELTA PARTITIONED BY (run_date)
        COMMENT 'Weighted dimension scorecard per run and pipeline (pipeline_name ALL = whole run)'""",
}


class Store:
    def __init__(self, spark, tables: Tables):
        self.spark = spark
        self.t = tables

    # ---- setup ------------------------------------------------------------------------
    def ensure_tables(self) -> None:
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(self.t.catalog)}.{quote_ident(self.t.schema)}")
        for key, ddl in _DDL.items():
            self.spark.sql(ddl.format(t=getattr(self.t, key)))

    # ---- rules ------------------------------------------------------------------------
    def upsert_rules(self, rules: Sequence[Rule]) -> int:
        now = datetime.now(timezone.utc)
        rows = [(r.rule_id, r.name, r.description, r.scope, r.check, r.severity, r.dimension, r.tags,
                 json.dumps(r.applies_to), json.dumps(r.params), r.enabled, now) for r in rules]
        df = self.spark.createDataFrame(
            rows,
            "rule_id string, name string, description string, scope string, check_type string, "
            "severity string, dimension string, tags array<string>, applies_to string, params string, "
            "enabled boolean, updated_at timestamp",
        )
        self._merge(df, self.t.rules, "t.rule_id = s.rule_id")
        return len(rows)

    def load_rules(self) -> List[Rule]:
        out = []
        for r in self.spark.table(self.t.rules).collect():
            out.append(Rule(
                rule_id=r.rule_id, name=r.name, description=r.description or "", scope=r.scope,
                check=r.check_type, severity=r.severity, dimension=r.dimension or "validity",
                tags=list(r.tags or []),
                applies_to=json.loads(r.applies_to or "{}"), params=json.loads(r.params or "{}"),
                enabled=bool(r.enabled)))
        return out

    # ---- pipelines --------------------------------------------------------------------
    def upsert_pipeline_tables(self, entries: Sequence[Dict[str, Any]]) -> int:
        now = datetime.now(timezone.utc)
        rows = [(e["pipeline_name"], e["table_name"], list(e.get("include_rules") or []),
                 list(e.get("exclude_rules") or []), list(e.get("include_tags") or []),
                 json.dumps(e.get("overrides") or {}), e.get("where_clause"),
                 bool(e.get("enabled", True)), now) for e in entries]
        df = self.spark.createDataFrame(
            rows,
            "pipeline_name string, table_name string, include_rules array<string>, "
            "exclude_rules array<string>, include_tags array<string>, overrides string, "
            "where_clause string, enabled boolean, updated_at timestamp",
        )
        self._merge(df, self.t.pipelines,
                    "t.pipeline_name = s.pipeline_name AND t.table_name = s.table_name")
        return len(rows)

    def load_pipeline_tables(self, pipeline: Optional[str]) -> List[Dict[str, Any]]:
        df = self.spark.table(self.t.pipelines).where("enabled = true")
        if pipeline:
            df = df.where(f"pipeline_name = {sql_literal(pipeline)}")
        return [r.asDict() for r in df.collect()]

    # ---- history ----------------------------------------------------------------------
    def load_histories(self, table_names: Sequence[str], max_days: int = 90) -> Dict[str, History]:
        """Prior-run metrics for many tables in ONE query (instead of one query per table)."""
        names = sorted(set(table_names))
        if not names:
            return {}
        in_list = ", ".join(sql_literal(t) for t in names)
        rows = self.spark.sql(f"""
            SELECT table_name, column_name, metric, value, value_str, run_date
            FROM {self.t.metrics}
            WHERE table_name IN ({in_list})
              AND run_date < current_date()
              AND run_date >= date_sub(current_date(), {int(max_days)})
            ORDER BY run_ts""").collect()
        per_day: Dict[tuple, float] = {}  # last write per (table, col, metric, day) wins (re-runs)
        sig: Dict[str, Optional[str]] = {}
        for r in rows:
            if r.metric == "schema_signature":
                sig[r.table_name] = r.value_str
            elif r.value is not None:
                per_day[(r.table_name, r.column_name, r.metric, r.run_date)] = r.value
        numeric: Dict[str, Dict[tuple, List[float]]] = {}
        for (tbl, col, metric, _day), v in sorted(per_day.items(), key=lambda kv: kv[0][3]):
            numeric.setdefault(tbl, {}).setdefault((col, metric), []).append(v)
        return {t: History(numeric=numeric.get(t, {}), schema_signature=sig.get(t)) for t in names}

    def load_history(self, table_name: str, max_days: int = 90) -> History:
        return self.load_histories([table_name], max_days)[table_name]

    # ---- results ----------------------------------------------------------------------
    def write_metrics(self, metrics: Sequence[Metric]) -> None:
        if not metrics:
            return
        rows = [(m.run_id, m.run_ts, m.run_ts.date(), m.table_name, m.column_name, m.metric,
                 m.value, m.value_str) for m in metrics]
        df = self.spark.createDataFrame(
            rows, "run_id string, run_ts timestamp, run_date date, table_name string, "
                  "column_name string, metric string, value double, value_str string")
        df.write.format("delta").mode("append").saveAsTable(self.t.metrics)

    def write_issues(self, issues: Sequence[Issue]) -> None:
        if not issues:
            return
        rows = [(i.run_id, i.run_ts, i.run_ts.date(), i.pipeline_name, i.table_name, i.column_name,
                 i.rule_id, i.rule_name, i.check_type, i.issue_type, i.severity, i.observed_value,
                 i.expected, i.failed_count, i.total_count, i.message, i.dimension) for i in issues]
        df = self.spark.createDataFrame(
            rows, "run_id string, run_ts timestamp, run_date date, pipeline_name string, "
                  "table_name string, column_name string, rule_id string, rule_name string, "
                  "check_type string, issue_type string, severity string, observed_value double, "
                  "expected string, failed_count bigint, total_count bigint, message string, dimension string")
        df.write.format("delta").mode("append").saveAsTable(self.t.issues)

    def write_check_results(self, results: Sequence[CheckResult]) -> None:
        if not results:
            return
        rows = [(r.run_id, r.run_ts, r.run_ts.date(), r.pipeline_name, r.table_name, r.column_name,
                 r.rule_id, r.dimension, r.score, r.passed) for r in results]
        df = self.spark.createDataFrame(
            rows, "run_id string, run_ts timestamp, run_date date, pipeline_name string, table_name string, "
                  "column_name string, rule_id string, dimension string, score double, passed boolean")
        df.write.format("delta").mode("append").saveAsTable(self.t.check_results)

    def write_scorecards(self, run_id: str, run_ts, items: Sequence[tuple]) -> None:
        """One Delta commit for every (pipeline_name, records) pair, instead of one per pipeline."""
        rows = [(run_id, run_ts, run_ts.date(), pipeline, r["dimension"], r["metric"], float(r["weight"]),
                 r["target"], r["current"], r["score"], r["target_met"], int(r["checks"]))
                for pipeline, records in items for r in records]
        if not rows:
            return
        df = self.spark.createDataFrame(
            rows, "run_id string, run_ts timestamp, run_date date, pipeline_name string, dimension string, "
                  "metric string, weight double, target string, current_pct double, score double, "
                  "target_met boolean, checks_evaluated bigint")
        df.write.format("delta").mode("append").saveAsTable(self.t.scorecard)

    def latest_run_id(self, pipeline: Optional[str] = None) -> Optional[str]:
        where = f"WHERE pipeline_name = {sql_literal(pipeline)}" if pipeline else ""
        rows = self.spark.sql(
            f"SELECT run_id FROM {self.t.check_results} {where} ORDER BY run_ts DESC LIMIT 1").collect()
        return rows[0].run_id if rows else None

    def load_dimension_scores(self, run_id: str, pipeline: Optional[str] = None,
                              table: Optional[str] = None) -> Dict[str, tuple]:
        conds = [f"run_id = {sql_literal(run_id)}"]
        if pipeline:
            conds.append(f"pipeline_name = {sql_literal(pipeline)}")
        if table:
            conds.append(f"table_name = {sql_literal(table)}")
        rows = self.spark.sql(f"""SELECT dimension, avg(score) AS s, count(*) AS n
                                  FROM {self.t.check_results} WHERE {' AND '.join(conds)}
                                  GROUP BY dimension""").collect()
        return {r.dimension: (float(r.s), int(r.n)) for r in rows}

    # ---- helpers ----------------------------------------------------------------------
    def _merge(self, df, target: str, on: str) -> None:
        view = "_lakecheck_stage_" + target.split(".")[-1].strip("`")
        df.createOrReplaceTempView(view)
        self.spark.sql(f"""MERGE INTO {target} t USING {view} s ON {on}
                           WHEN MATCHED THEN UPDATE SET *
                           WHEN NOT MATCHED THEN INSERT *""")
