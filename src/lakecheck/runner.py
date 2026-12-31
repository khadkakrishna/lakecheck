"""Public SDK entry point: LakeCheck."""
from __future__ import annotations

import json
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from . import checks, config_validation, profiler, rowlevel
from .engine import (ISSUE_EXECUTION_ERROR, CheckResult, History, Issue, Metric, RunContext,
                     evaluate_table, parse_overrides)
from .rules import SEVERITIES, Rule, load_rules_json, select_rules
from .scorecard import DimensionSpec, Scorecard, aggregate, build_scorecard, load_scorecard_config
from .store import Store, Tables

log = logging.getLogger("lakecheck")


class LakeCheckError(Exception):
    """Raised by RunResult.raise_if() when issues at/above a severity exist."""


@dataclass
class RunResult:
    run_id: str
    tables_checked: List[str] = field(default_factory=list)
    issues: List[Issue] = field(default_factory=list)
    check_results: List[CheckResult] = field(default_factory=list)
    specs: Optional[List[DimensionSpec]] = None  # scorecard config used by scorecard()

    def scorecard(self, pipeline: Optional[str] = None, table: Optional[str] = None) -> Scorecard:
        """Weighted dimension scorecard for this run (optionally one pipeline or table). No Spark needed."""
        rs = [r for r in self.check_results
              if (pipeline is None or r.pipeline_name == pipeline) and (table is None or r.table_name == table)]
        return build_scorecard(aggregate(rs), self.specs)

    def count(self, min_severity: str = "low") -> int:
        floor = SEVERITIES.index(min_severity)
        return sum(1 for i in self.issues if SEVERITIES.index(i.severity) >= floor)

    def raise_if(self, min_severity: str = "critical") -> None:
        """Fail the calling job if any issue is at or above `min_severity`."""
        n = self.count(min_severity)
        if n:
            raise LakeCheckError(
                f"{n} data quality issue(s) >= {min_severity} in run {self.run_id}. "
                f"See the lakecheck_issues table.")

    def summary(self) -> Dict[str, Any]:
        by_sev = {s: sum(1 for i in self.issues if i.severity == s) for s in SEVERITIES}
        return {"run_id": self.run_id, "tables_checked": len(self.tables_checked),
                "issues": len(self.issues), "by_severity": by_sev,
                "overall_score": self.scorecard().overall}


class LakeCheck:
    """Data quality SDK. Usable from any Databricks job / notebook.

        dq = LakeCheck(spark, catalog="main", schema="data_quality")
        result = dq.run(pipeline="orders_daily")
        result.raise_if("critical")      # optional: fail the job
    """

    def __init__(self, spark, catalog: str = "main", schema: str = "data_quality",
                 create_tables: bool = True, scorecard_config: Optional[str] = None):
        """scorecard_config: path to a JSON file of dimensions/weights/targets (default: bundled)."""
        self.spark = spark
        self.specs = load_scorecard_config(scorecard_config)
        self.store = Store(spark, Tables(catalog, schema))
        if create_tables:
            self.store.ensure_tables()

    # ---- one-time / CI setup -----------------------------------------------------------
    def sync_rules(self, path: Optional[str] = None) -> int:
        """Upsert rules from a JSON file (default: bundled rules) into lakecheck_rules."""
        return self.store.upsert_rules(load_rules_json(path))

    def _known_rules(self) -> List[Rule]:
        return self.store.load_rules() or load_rules_json()

    @staticmethod
    def _raise_on(errors: List[str], warnings: List[str], what: str) -> None:
        for w in warnings:
            log.warning("%s: %s", what, w)
        if errors:
            raise ValueError(f"Invalid {what}: {len(errors)} problem(s)\n  - " + "\n  - ".join(errors))

    def sync_pipelines(self, path: str) -> int:
        """Upsert pipeline -> table/rule selections from a JSON file into lakecheck_pipeline_config.

        The file is validated first (unknown keys, rule ids, tags, misplaced params ...). All problems
        are reported together and nothing is written if there are any.
        """
        with open(path, encoding="utf-8") as f:
            cfg = json.load(f)
        errors, warnings = config_validation.validate_pipeline_config(cfg, self._known_rules())
        self._raise_on(errors, warnings, f"pipeline config {path}")
        entries = []
        for p in cfg["pipelines"]:
            for t in p["tables"]:
                checks.quote_table(t["table"])
                entries.append({
                    "pipeline_name": p["pipeline_name"], "table_name": t["table"],
                    "include_rules": t.get("include_rules", p.get("include_rules")),
                    "exclude_rules": t.get("exclude_rules", p.get("exclude_rules")),
                    "include_tags": t.get("include_tags", p.get("include_tags")),
                    "overrides": t.get("overrides"), "where_clause": t.get("where_clause"),
                    "enabled": t.get("enabled", p.get("enabled", True)),
                })
        return self.store.upsert_pipeline_tables(entries)

    def register_pipeline(self, pipeline: str, table: str, include_rules: Optional[Sequence[str]] = None,
                          exclude_rules: Optional[Sequence[str]] = None,
                          include_tags: Optional[Sequence[str]] = None,
                          overrides: Optional[Dict[str, Any]] = None,
                          where_clause: Optional[str] = None) -> None:
        """Programmatic alternative to sync_pipelines() (same validation)."""
        entry = {"table": table, "include_rules": include_rules, "exclude_rules": exclude_rules,
                 "include_tags": include_tags, "overrides": overrides}
        errors, warnings = config_validation.validate_pipeline_config(
            {"pipelines": [{"pipeline_name": pipeline, "tables": [{k: v for k, v in entry.items() if v is not None}]}]},
            self._known_rules())
        self._raise_on(errors, warnings, f"pipeline {pipeline!r} / {table}")
        self.store.upsert_pipeline_tables([{
            "pipeline_name": pipeline, "table_name": table, "include_rules": include_rules,
            "exclude_rules": exclude_rules, "include_tags": include_tags,
            "overrides": overrides, "where_clause": where_clause}])

    # ---- row-level: annotate / split a DataFrame inside a job ------------------------------
    def _row_plan(self, df, pipeline, table, rule_ids, tags, overrides):
        all_rules = self.store.load_rules()
        if pipeline and table:
            entry = next((t for t in self.store.load_pipeline_tables(pipeline) if t["table_name"] == table), None)
            if entry is None:
                raise RuntimeError(f"No lakecheck_pipeline_config entry for pipeline={pipeline!r}, table={table!r}")
            rules = select_rules(all_rules, entry.get("include_rules"), entry.get("exclude_rules"),
                                 entry.get("include_tags"))
            ov = entry["overrides"] if isinstance(entry.get("overrides"), dict) else parse_overrides(entry.get("overrides"))
        elif rule_ids or tags:
            rules, ov = select_rules(all_rules, rule_ids, None, tags), dict(overrides or {})
        else:
            raise ValueError("Choose rules explicitly: pass rule_ids=, tags=, or pipeline= together with table=")
        columns = [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields]
        plan = rowlevel.plan_row_conditions(rules, columns, ov)
        for rule_id, why in plan.skipped:
            log.info("row-level: skipped %s (%s)", rule_id, why)
        return plan

    def apply_rules(self, df, *, pipeline: Optional[str] = None, table: Optional[str] = None,
                    rule_ids: Optional[Sequence[str]] = None, tags: Optional[Sequence[str]] = None,
                    overrides: Optional[Dict[str, Any]] = None, fail_on: str = "high"):
        """Return `df` plus two array<struct> columns: `_lakecheck_errors` (violations with severity >= fail_on)
        and `_lakecheck_warnings` (lower severities). Only row-level checks run; others are skipped and logged.

        Rules come from `pipeline`+`table` (the same config the scheduled run uses) or from
        `rule_ids` / `tags` with optional `overrides`. Nothing is written anywhere.
        """
        from pyspark.sql import functions as F  # lazy: the package imports without pyspark

        plan = self._row_plan(df, pipeline, table, rule_ids, tags, overrides)
        errors, warnings = rowlevel.split_columns_sql("_lakecheck_all", fail_on)
        return (df.withColumn("_lakecheck_all", F.expr(rowlevel.violations_sql(plan.conditions)))
                .withColumn(rowlevel.ERRORS_COL, F.expr(errors))
                .withColumn(rowlevel.WARNINGS_COL, F.expr(warnings))
                .drop("_lakecheck_all"))

    def split(self, df, **kwargs):
        """(valid_df, invalid_df). Invalid rows have at least one violation at/above `fail_on` and keep
        `_lakecheck_errors`; valid rows keep only `_lakecheck_warnings`. Same arguments as apply_rules()."""
        annotated = self.apply_rules(df, **kwargs)
        cond = f"size({rowlevel.ERRORS_COL}) > 0"
        valid = annotated.where(f"NOT ({cond})").drop(rowlevel.ERRORS_COL)
        invalid = annotated.where(cond).drop(rowlevel.WARNINGS_COL)
        return valid, invalid

    # ---- profiling ---------------------------------------------------------------------
    def profile(self, table: str, **options: Any) -> profiler.ProfileResult:
        """Sample `table`, compute column stats and SUGGEST rule overrides. Nothing is saved or applied.

        Options: see profiler.ProfileOptions (sample_fraction, limit, where, max_null_ratio,
        distinct_ratio, max_in_count, remove_outliers, num_sigmas, range_margin, ...).
        Review `result.explain()`, edit if needed, then `register_profile()` or `result.save(path)`.
        """
        opt = profiler.ProfileOptions(**options)
        qtable = checks.quote_table(table)
        columns = [{"name": f.name, "type": f.dataType.simpleString()}
                   for f in self.spark.table(qtable).schema.fields]
        where = f" WHERE {opt.where}" if opt.where else ""
        view = f"_lakecheck_profile_{uuid.uuid4().hex[:12]}"
        sample = (self.spark.sql(f"SELECT * FROM {qtable}{where}")
                  .sample(fraction=opt.sample_fraction, seed=opt.seed).limit(opt.limit))
        sample.createOrReplaceTempView(view)
        try:
            def run_agg(exprs: Dict[str, str]) -> Dict[str, Any]:
                select = ", ".join(f"{e} AS {a}" for a, e in exprs.items())
                return self.spark.sql(f"SELECT {select} FROM {view}").first().asDict()

            def get_values(col: str, n: int) -> List[Any]:
                q = checks.quote_ident(col)
                rows = self.spark.sql(f"SELECT DISTINCT {q} AS v FROM {view} WHERE {q} IS NOT NULL LIMIT {n + 1}").collect()
                return [r.v for r in rows]

            return profiler.profile(table, columns, run_agg, get_values, opt)
        finally:
            self.spark.catalog.dropTempView(view)

    def register_profile(self, result: profiler.ProfileResult, pipeline: str,
                         include_rules: Optional[Sequence[str]] = None) -> None:
        """Save reviewed profile suggestions as this pipeline's config for the table.

        Replaces any existing lakecheck_pipeline_config entry for (pipeline, table), including its overrides.
        With include_rules=None every enabled rule runs, so the suggested rules are included.
        """
        self.register_pipeline(pipeline, result.table, include_rules=include_rules,
                               overrides=result.overrides(), where_clause=result.options.where)

    # ---- run ---------------------------------------------------------------------------
    def run(self, pipeline: Optional[str] = None, tables: Optional[Sequence[str]] = None,
            rule_ids: Optional[Sequence[str]] = None, tags: Optional[Sequence[str]] = None,
            overrides: Optional[Dict[str, Any]] = None, where_clause: Optional[str] = None,
            write_results: bool = True, write_scorecard: bool = True,
            max_parallelism: int = 4) -> RunResult:
        """Run checks.

        Tables are checked concurrently (`max_parallelism` threads; 1 = sequential). Each table is one
        Spark job plus any reference-table queries, so parallelism hides per-job latency; raise it for many
        small tables, lower it for a few very large ones on a busy cluster.

        - pipeline="x"            : tables/rules from lakecheck_pipeline_config for pipeline x
        - tables=[...]            : ad-hoc run; select rules with rule_ids= and/or tags=
        - pipeline=None, tables=None : every enabled pipeline entry
        """
        all_rules = self.store.load_rules()
        if not all_rules:
            raise RuntimeError("lakecheck_rules is empty - call sync_rules() first.")

        if tables:
            errors, warnings = config_validation.validate_overrides(overrides, all_rules)
            self._raise_on(errors, warnings, "overrides")
            targets = [{"pipeline_name": pipeline or "adhoc", "table_name": t,
                        "include_rules": list(rule_ids or []), "exclude_rules": [],
                        "include_tags": list(tags or []), "overrides": json.dumps(overrides or {}),
                        "where_clause": where_clause} for t in tables]
        else:
            targets = self.store.load_pipeline_tables(pipeline)
            if not targets:
                raise RuntimeError(f"No enabled lakecheck_pipeline_config entries for pipeline={pipeline!r}")

        now = datetime.now(timezone.utc)
        result = RunResult(run_id=uuid.uuid4().hex, specs=self.specs)
        all_metrics: List[Metric] = []
        histories = self.store.load_histories([t["table_name"] for t in targets])  # one query for all tables

        def work(tgt: Dict[str, Any]):
            table = tgt["table_name"]
            ctx = RunContext(result.run_id, now, tgt["pipeline_name"])
            try:
                return (table, *self._check_table(ctx, tgt, all_rules, histories.get(table)))
            except Exception as e:  # one bad table must not stop the rest
                log.exception("DQ run failed for %s", table)
                return (table, [Issue(
                    ctx.run_id, now, ctx.pipeline_name, table, None, "LAKECHECK_EXECUTION", "Check execution failed",
                    "execution", ISSUE_EXECUTION_ERROR, "high", None, None, None, None,
                    f"{type(e).__name__}: {str(e)[:500]}")], [], [])

        workers = max(1, min(int(max_parallelism), len(targets)))
        if workers > 1:
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="lakecheck") as pool:
                outcomes = list(pool.map(work, targets))  # map keeps input order, so results are deterministic
        else:
            outcomes = [work(t) for t in targets]
        for table, issues, metrics, results in outcomes:
            result.tables_checked.append(table)
            result.issues.extend(issues)
            result.check_results.extend(results)
            all_metrics.extend(metrics)

        if write_results:
            self.store.write_metrics(all_metrics)
            self.store.write_issues(result.issues)
            self.store.write_check_results(result.check_results)
            if write_scorecard:
                self._write_scorecards(result, now)
        log.info("DQ run %s: %s", result.run_id, result.summary())
        return result

    def _write_scorecards(self, result: RunResult, now: datetime) -> None:
        pipelines = sorted({r.pipeline_name for r in result.check_results})
        items = [(name, result.scorecard(pipeline=name).to_records()) for name in pipelines]
        if len(pipelines) > 1:
            items.append(("ALL", result.scorecard().to_records()))
        self.store.write_scorecards(result.run_id, now, items)  # one commit

    def scorecard(self, run_id: Optional[str] = None, pipeline: Optional[str] = None,
                  table: Optional[str] = None) -> Scorecard:
        """Scorecard for a stored run (default: the latest run, optionally of one pipeline / table)."""
        rid = run_id or self.store.latest_run_id(pipeline)
        if not rid:
            raise RuntimeError("No check results found; run dq.run(...) first.")
        return build_scorecard(self.store.load_dimension_scores(rid, pipeline, table), self.specs)

    def _check_table(self, ctx: RunContext, tgt: Dict[str, Any], all_rules: List[Rule],
                     history: Optional[History] = None):
        table = tgt["table_name"]
        qtable = checks.quote_table(table)
        rules = select_rules(all_rules, tgt.get("include_rules"), tgt.get("exclude_rules"),
                             tgt.get("include_tags"))
        overrides = tgt["overrides"] if isinstance(tgt.get("overrides"), dict) else parse_overrides(tgt.get("overrides"))
        columns = [{"name": f.name, "type": f.dataType.simpleString()}
                   for f in self.spark.table(qtable).schema.fields]
        where = f" WHERE {tgt['where_clause']}" if tgt.get("where_clause") else ""

        def run_query(exprs: Dict[str, str]) -> Dict[str, Any]:
            select = ", ".join(f"{e} AS {a}" for a, e in exprs.items())
            return self.spark.sql(f"SELECT {select} FROM {qtable}{where}").first().asDict()

        def run_sql(sql: str) -> Any:
            return self.spark.sql(sql).first()[0]

        history = history if history is not None else self.store.load_history(table)
        return evaluate_table(ctx, table, columns, rules, overrides, run_query, history,
                              run_sql=run_sql, where=tgt.get("where_clause") or "")
