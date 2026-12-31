# lakecheck

Schema-driven data quality checks and anomaly detection for Databricks. `lakecheck` is a Python package
that any job or notebook can import (`from lakecheck import LakeCheck`). It reads each table's schema, applies the
rules you select for that pipeline in **one scan per table**, and writes every rule breach or
anomaly to **one table**.

## How it works

```
rules JSON ──sync_rules()──▶ lakecheck_rules              (rule catalogue)
pipelines JSON ─sync_pipelines()─▶ lakecheck_pipeline_config   (pipeline → tables → selected rules)

lc.run("orders_daily")
   ├─ read schema of each table (spark.table(...).schema)
   ├─ select rules (ids / tags / excludes) and match them to columns by type + name regex
   ├─ one SELECT per table computes row count, per-column null counts and every rule probe
   ├─ compare with history in lakecheck_metrics (z-score) and the last schema snapshot
   ├─ append run profile ──▶ lakecheck_metrics        (history for anomaly detection)
   ├─ append failures    ──▶ lakecheck_issues         (the single report table)
   └─ score every check  ──▶ lakecheck_check_results ─▶ lakecheck_scorecard (weighted dimensions)
```

| Table | Purpose |
|---|---|
| `lakecheck_rules` | Rule catalogue, populated from JSON |
| `lakecheck_pipeline_config` | Per pipeline and table: which rules, overrides, optional `where_clause` |
| `lakecheck_metrics` | Per-run row count, null %, schema signature (anomaly baseline) |
| **`lakecheck_issues`** | **Rule breaches and anomalies.** Filter by `run_id` / `run_date`, `severity`, `issue_type`, `dimension` |
| `lakecheck_check_results` | Every evaluated check, pass or fail, with a 0-100 quality score and its dimension. Input to the scorecard |
| `lakecheck_scorecard` | Weighted dimension scorecard per run and pipeline, for trending |

`lakecheck_issues.issue_type`: `RULE_BREACH`, `ANOMALY`, `CONFIG_ERROR` (e.g. override names a missing
column) or `EXECUTION_ERROR` (a table failed to scan; other tables still run).

## Quick start

```bash
pip install lakecheck                 # from PyPI, once published
# or build locally and upload dist/*.whl to a UC Volume for the job cluster:
python -m build --wheel
```

```python
from lakecheck import LakeCheck

lc = LakeCheck(spark, catalog="main", schema="data_quality")   # creates the 6 tables
lc.sync_rules()                                  # bundled rules, or lc.sync_rules("my_rules.json")
lc.sync_pipelines("pipelines.json")              # see examples/pipelines.json

result = lc.run(pipeline="orders_daily")         # or run() for every enabled pipeline; tables run in parallel
result.raise_if("critical")                      # optional: fail the calling job
print(result.scorecard())                        # weighted quality scorecard (see below)
```

Ad-hoc, without a pipeline entry:
`lc.run(tables=["main.sales.orders"], rule_ids=["ROW_COUNT_MIN", "NOT_NULL_KEYS"])`
or select by tag with `tags=["completeness"]`.

To check on the way out of an existing job, add `lc.run(pipeline="my_pipeline")` as the last
step of the job. For the daily schedule, deploy `examples/databricks.yml`
(notebook: `examples/run_lakecheck_notebook.py`).

## Rules JSON

```json
{
  "rule_id": "NON_NEGATIVE_AMOUNTS", "name": "...", "scope": "column",
  "check": "non_negative", "severity": "high", "tags": ["validity"],
  "applies_to": {"data_types": ["numeric"], "column_regex": "(amount|price|qty)"},
  "params": {"max_fail_pct": 0}
}
```

- `scope`: `column` (runs on every matching column) or `table`.
- `applies_to`: `data_types` (`string|numeric|timestamp|date|boolean|any`), `column_regex` (on the
  column name), `type_regex` (on the raw Spark type, e.g. `^(float|double)$`),
  `requires_explicit_columns` (column rule runs only on columns named in the override) or
  `requires_override` (table rule runs only when the table's override configures it).
- New rules are JSON-only if they reuse an existing `check` (for example a new regex format).
  A new check type needs a builder and evaluator in [checks.py](src/lakecheck/checks.py).
- `dimension`: scorecard dimension the rule counts toward (`accuracy|completeness|consistency|timeliness|validity|uniqueness`,
  default `validity`). Re-tag any rule by editing its JSON.
- `severity`: `low|medium|high|critical`. `enabled: false` removes a rule from all pipelines.

## Rule catalogue (62 rules)

32 run automatically once selected. The other 30 need an override that names columns or
supplies parameters, and are skipped quietly on tables that don't configure them. Rule ids and
check names follow the vocabulary of Great Expectations, Soda, Deequ, dbt, AWS Glue DQDL and
Databricks DQX.

| Area | Rules (auto = runs without config) | Comparable in other tools |
|---|---|---|
| Completeness | `NOT_NULL_KEYS` (auto), `NOT_EMPTY_STRING` (auto), `PLACEHOLDER_NULLS` (auto), `NOT_NULL_COLUMNS`, `NO_MISSING_PERIODS` (no empty hour/day/week/month between first and last value) | dbt `not_null`, Glue `IsComplete`/`Completeness`, Soda `missing_count`, DQX `is_not_null_and_not_empty` |
| Validity | `NON_NEGATIVE_AMOUNTS` (auto), `POSITIVE_VALUES`, `NO_NAN_INF` (auto), `IN_RANGE`, `ACCEPTED_VALUES`, `STRING_LENGTH`, `NO_PADDING_WHITESPACE` (auto), `LATITUDE_RANGE` / `LONGITUDE_RANGE` / `PERCENTAGE_RANGE` (auto, by column name) | GE `values_to_be_between` / `in_set`, Glue `ColumnValues`/`ColumnLength`, DQX `is_in_range`/`is_in_list`/`is_latitude` |
| Formats | `EMAIL_FORMAT`, `UUID_FORMAT`, `IPV4_FORMAT`, `URL_FORMAT`, `PHONE_FORMAT`, `COUNTRY_CODE_ISO2`, `CURRENCY_CODE_ISO4217`, `VALID_DATE_STRING`, `CARD_NUMBER_LUHN` (Luhn check digit), `VALID_JSON` (all auto, by column name) | DQX `is_valid_email`/`is_valid_uuid`/`is_valid_ipv4_address`/`is_valid_url`/`is_valid_country_code`/`is_valid_currency_code`/`is_valid_date`, GE `match_regex` |
| Timeliness | `FRESHNESS`, `FRESHNESS_AUTO` (auto, on `updated_at`-style columns), `RECORD_FRESHNESS` (share of records within an SLA, or event-to-ingest lag), `NO_FUTURE_TIMESTAMPS` (auto), `SENTINEL_DATES` (auto) | Soda `freshness`, dbt `recency`, Glue `DataFreshness`, DQX `is_not_in_future` |
| Uniqueness / keys | `UNIQUE_KEY`, `COMPOSITE_UNIQUE`, `REFERENTIAL_INTEGRITY`, `NOT_CONSTANT`, `DISTINCT_COUNT_BETWEEN` | dbt `unique`/`relationships`/`unique_combination_of_columns`, Glue `IsUnique`/`ReferentialIntegrity`/`DistinctValuesCount`, DQX `is_unique`/`foreign_key` |
| Statistics | `MEAN_BETWEEN`, `STDDEV_BETWEEN`, `SUM_BETWEEN`, `MIN_BETWEEN`, `MAX_BETWEEN`, `MEDIAN_BETWEEN`, `NO_OUTLIERS_MAD` | Glue `Mean`/`StandardDeviation`/`Sum`, GE `column_mean_to_be_between`, DQX `is_aggr_not_greater_than` |
| Volume / reconciliation | `ROW_COUNT_MIN` (auto), `ROW_COUNT_MAX`, `ROW_COUNT_CHANGE` (auto), `ROW_COUNT_MATCH`, `AGGREGATE_MATCH` (count/sum/avg/min/max vs a reference table, optionally per group) | Glue `RowCount`/`RowCountMatch`, Soda `row_count` + `change`, dbt `equal_rowcount` |
| Schema | `SCHEMA_DRIFT` (auto), `REQUIRED_COLUMNS`, `COLUMN_COUNT_BETWEEN`, `SNAKE_CASE_COLUMN_NAMES` (auto), `SENSITIVE_COLUMN_NAMES` (auto) | Glue `ColumnExists`/`SchemaMatch`/`ColumnCount`/`ColumnNamesMatchPattern`, Soda `schema` checks |
| Privacy | `PII_SSN_IN_TEXT`, `PII_CARD_IN_TEXT`, `PII_EMAIL_IN_TEXT` (all auto, on free-text columns) | DQX `does_not_contain_pii` |
| Anomaly | `ROW_COUNT_ANOMALY` (auto), `NULL_PCT_ANOMALY` (auto), `MEAN_ANOMALY`, `DISTINCT_COUNT_ANOMALY` | Soda anomaly detection, Glue `DetectAnomalies`/dynamic rules, DQX `has_no_aggr_outliers` |
| Custom SQL | `SQL_EXPRESSION`, `AGGREGATE_EXPRESSION`, `CUSTOM_SQL` (a guarded SELECT returning one number) | dbt `expression_is_true`, Deequ `satisfies`, Glue `CustomSql`, DQX `sql_expression` |

Run `lakecheck rules` (or `lakecheck rules --tag completeness`, `--json`) for the live list, and
`lakecheck checks in_range` for the params a check accepts. Each rule's `description` explains the override it needs.

**Not implemented**: geometry checks, column correlation / entropy, row-by-row dataset diffs
(`compare_datasets`), JSON-schema checks (`VALID_JSON` only checks that a value parses), and ML-based
anomaly models. `SQL_EXPRESSION`, `AGGREGATE_MATCH` and `CUSTOM_SQL` cover most one-off cases.

### Rules that need configuration

Overrides go in the pipeline config, keyed by `rule_id`. Use a list to apply one rule several times:

```json
"overrides": {
  "REFERENTIAL_INTEGRITY": {"columns": ["customer_id"],
      "params": {"ref_table": "main.crm.customers", "ref_column": "customer_id"}},
  "COMPOSITE_UNIQUE": {"columns": ["order_id", "line_no"]},
  "MEAN_BETWEEN": {"columns": ["amount"], "params": {"min": 10, "max": 500}},
  "REQUIRED_COLUMNS": {"columns": ["order_id", "amount"], "params": {"types": {"order_id": "bigint"}}},
  "ROW_COUNT_MATCH": {"params": {"ref_table": "main.raw.orders_landing", "min_ratio": 0.98}},
  "SQL_EXPRESSION": [
    {"params": {"name": "ship after order", "expression": "ship_date >= order_date"}},
    {"params": {"name": "total adds up", "expression": "abs(total - (subtotal + tax)) < 0.01"}}
  ]
}
```

`REFERENTIAL_INTEGRITY` and `ROW_COUNT_MATCH` run as separate queries (an anti-join and a count
on the reference table). Everything else shares the table's single scan.

Rule params may be a SQL fragment (`expression`, `ref_where`). They are trusted config, like
`where_clause`. Aggregate names (`agg`) are whitelisted, and table and column names are
validated or quoted.

### Conditional checks (`filter`)

Add `filter` to any override to check only rows that match a condition. The failure % uses the
**filtered** row count as its denominator:

```json
"NOT_NULL_COLUMNS": {"columns": ["ship_date"], "filter": "status = 'SHIPPED'"}
```

Works for row-level checks and `UNIQUE_KEY`. Table-level checks (aggregates, reference matches,
`COMPOSITE_UNIQUE`) don't accept it; use the table's `where_clause` for those. An invalid `filter`
or expression only breaks its own rule (reported as `CONFIG_ERROR`), not the table's scan.

## Row-level quarantine: `split()`

The nightly run reports on tables. Inside a job, `split()` applies the **same rules** to a DataFrame and
separates good rows from bad ones before you write them:

```python
valid, invalid = lc.split(df, pipeline="orders_daily", table="main.sales.orders", fail_on="high")
# or ad hoc:
valid, invalid = lc.split(df, rule_ids=["NOT_NULL_KEYS", "NON_NEGATIVE_AMOUNTS", "UNIQUE_KEY"],
                          overrides={"UNIQUE_KEY": {"columns": ["order_id"]}})
valid.write.mode("append").saveAsTable("main.sales.orders")
invalid.write.mode("append").saveAsTable("main.sales.orders_quarantine")
```

- `invalid` rows have at least one violation with severity >= `fail_on` (default `high`) and carry
  `_lakecheck_errors`: `array<struct<rule_id, rule_name, column, severity, dimension, message>>`.
- `valid` rows carry `_lakecheck_warnings` for lower-severity violations, so nothing is silently dropped.
  `lc.apply_rules(df, ...)` returns one DataFrame with both columns if you want to route it yourself.
- Row-level checks only (not null, regex, ranges, accepted values, uniqueness, `SQL_EXPRESSION`,
  `RECORD_FRESHNESS`, ...). Table-level and reference-table checks are skipped and logged.
- `max_fail_pct` does not apply per row: a row either violates the rule or it doesn't.
- Rules must be named explicitly (`rule_ids`, `tags`, or `pipeline` + `table`) so a stray call can't
  quarantine rows under every enabled rule.
- Uniqueness uses a window over the DataFrame, so it shuffles by the key.

## Comparison with Databricks Labs DQX

`lakecheck` borrows ideas from [DQX](https://databrickslabs.github.io/dqx/) (profiling, row-level split,
conditional checks, reconciliation) but shares no code. DQX is distributed under the Databricks License,
so its source and data files are not copied here.

| Capability | DQX | lakecheck |
|---|---|---|
| Row-level checks, good/bad split with error columns | yes | yes (`split()`, `apply_rules()`) |
| Per-check filter | yes | yes (`filter`) |
| Profiler that suggests checks | yes | yes (`profile()`) |
| Table-level reports, history, weighted scorecard | summary metrics + dashboard | `lakecheck_issues`, `lakecheck_scorecard`, anomaly history |
| Reconciliation with a reference table | `compare_datasets`, `aggr_matches_dataset` | `AGGREGATE_MATCH`, `ROW_COUNT_MATCH`, `REFERENTIAL_INTEGRITY` |
| Record freshness / lag | `is_data_fresh` | `RECORD_FRESHNESS` |
| Outliers | MAD | `NO_OUTLIERS_MAD`, z-score anomaly rules |
| Rules stored in YAML / tables | yes | JSON, synced to Delta tables |
| ML anomaly models, NLP PII detection, LLM key detection, geo checks, data-contract import, streaming | yes | no |

## Profiling: suggest rules from your data

Writing overrides by hand for every table is slow. The profiler (modelled on the
[Databricks Labs DQX profiler](https://databrickslabs.github.io/dqx/docs/guide/data_profiling/))
samples a table, computes column stats and **suggests** overrides. It never saves or applies
anything by itself.

```python
r = lc.profile("main.sales.orders", where="order_date >= date_sub(current_date(), 30)",
               sample_fraction=0.3, limit=100_000)
print(r.explain())                      # what was suggested and why
r.save("orders_profile.json")           # reviewable file: overrides, suggestions, per-column stats
lc.register_profile(r, pipeline="orders_daily")   # after review: write to lakecheck_pipeline_config
```

`r.overrides()` / `r.to_pipeline_table()` give the same structure as `pipelines.json`, so you can
paste the output into that file instead.

| Suggested rule | When | Parameters |
|---|---|---|
| `NOT_NULL_COLUMNS` | null ratio <= `max_null_ratio` (1%) | `max_fail_pct` = observed null % + `null_slack_pct` (0.5) |
| `ACCEPTED_VALUES` | <= `max_in_count` (20) distinct values and distinct/non-null <= `distinct_ratio` (5%) | the observed values |
| `IN_RANGE` | numeric column with spread | observed min/max widened by `range_margin` (10% of the span), kept >= 0 for non-negative columns. `remove_outliers=True` clips to mean ± `num_sigmas` × stddev |
| `UNIQUE_KEY` | key-like name (`id`, `*_id`, `*_key`) and distinct ratio >= `unique_ratio` (0.99) | none |

Things to know:

- **A sample is not the table.** Ranges and value lists come from sampled rows, so rare but legitimate
  values will be flagged on the first full run. Review the suggestions, widen `range_margin`, or raise
  `max_in_count`. Distinct counts are approximate (HyperLogLog), so `UNIQUE_KEY` is a candidate,
  not proof.
- Tables with fewer than `min_rows` (100) sampled rows get no suggestions.
- `register_profile()` **replaces** the existing `(pipeline, table)` entry in `lakecheck_pipeline_config`,
  including its overrides. Merge by hand if the table already has a config.
- Drift baselines: DQX saves summary stats to compare later. `lakecheck` already does this on every run by
  storing row count and null % per column in `lakecheck_metrics`, and it flags drift through the anomaly rules.
  Use `MEAN_ANOMALY` / `DISTINCT_COUNT_ANOMALY` for per-column value drift.
- Not included: geospatial profiling, LLM primary-key detection, and Lakeflow / DLT expectation export.

## Performance

- **Parallel tables.** `lc.run(..., max_parallelism=4)` checks tables concurrently in a thread pool
  (`1` = sequential). Each table is one scan plus any reference-table queries, so parallelism hides
  per-job latency. Raise it for many small or medium tables. Lower it for a few very large tables, or
  when the cluster is shared and busy. Results keep input order and are identical to a sequential run.
  In a local benchmark of 8 small tables on 4 cores, `max_parallelism=4` was about 30% faster than the
  previous sequential run; gains on a real cluster depend on table size and cluster capacity.
- **One scan per table.** Every rule probe, plus the row count and per-column null counts, share a
  single `SELECT`. Reference-table checks (`REFERENTIAL_INTEGRITY`, `AGGREGATE_MATCH`, ...) are separate queries.
- **Batched metadata.** History for all tables is read in one query, and a run writes each output table
  (metrics, issues, check results, scorecards) in a single commit.
- **Small reference tables:** add `"broadcast_ref": true` to a `REFERENTIAL_INTEGRITY` override's params to
  hint a broadcast join. Spark already broadcasts tables under its size threshold, so this only helps
  when the reference table is small but over that threshold.
- **Big tables:** use `where_clause` to scan only recent partitions, and `filter` to restrict one rule.
  `profile()` samples (`sample_fraction`, `limit`) rather than reading everything.
- **`split()` inside a job:** if you write both outputs, persist the input first (`df.persist()`),
  otherwise the source is read and the uniqueness window is computed once per output.

## Config validation

`sync_pipelines()`, `register_pipeline()` and `run(overrides=...)` validate their input before anything
is written. Unknown keys used to be ignored silently, so a typo such as `include_rule` meant "no
selection" and the pipeline ran every rule. Now all problems are reported together with suggestions:

```
ValueError: Invalid pipeline config pipelines.json: 2 problem(s)
  - pipelines[0] (oops): unknown key 'include_rule' (did you mean 'include_rules'?); allowed: [...]
  - pipelines[0] (oops).tables[0] (main.s.t).overrides: unknown rule_id 'UNIQUE_KY' (did you mean 'UNIQUE_KEY'?)
```

It also checks rule ids and tags, override shapes (for example `filter` placed inside `params`),
table names, and duplicate (pipeline, table) entries. An override for a rule the table does not select
produces a warning, because it never runs.

**Params are validated too.** Every check declares the params it reads ([params.py](src/lakecheck/params.py)),
and overrides are checked once merged with the rule's defaults:

```
  - ...overrides.IN_RANGE.params: unknown param 'mn' for check 'in_range' (did you mean 'min'?)
  - ...overrides.NOT_NULL_COLUMNS.params: 'max_fail_pct' must be <= 100, got 150
  - ...overrides.MEAN_BETWEEN.params: 'min' (500) must be <= 'max' (10)
  - ...overrides.ACCEPTED_VALUES.params: 'values' must not be empty
```

That covers names, types (`"5"` is not a number), ranges, choices (`agg`, `direction`, `grain`), required
params, min <= max pairs, reference-table names and `CUSTOM_SQL` being a single SELECT. Regexes used in
Spark are Java regex, so one that doesn't compile in Python only warns. The same spec is applied:

- when rules are loaded (`sync_rules()`, `load_rules_json()`): unknown rule keys, `applies_to` keys,
  data types and regexes are reported, every bad rule at once;
- by `run(tables=..., overrides=...)`, `apply_rules()` / `split()`, which also reject unknown tags, invalid
  table names, `max_parallelism < 1` and unknown severities before any Spark job starts;
- by the engine, for config already stored in `lakecheck_pipeline_config`: a bad instance becomes a
  `CONFIG_ERROR` for that rule only.

Errors are raised as `lakecheck.ConfigError` (a `ValueError`) with `.errors` and `.warnings` lists.

### Validate in CI, without Spark

```bash
lakecheck validate pipelines.json                  # bundled rules
lakecheck validate pipelines/*.json --rules my_rules.json --strict   # warnings fail too
```

Exit code 1 on any error, so a PR to the config repository fails before a bad config is synced.
`lc.validate_config("pipelines.json")` does the same against the rules synced to the workspace.

## Selecting rules for a pipeline

In `pipelines.json`, per pipeline or per table (table wins):

| Field | Effect |
|---|---|
| `include_rules: ["A","B"]` | Exactly these rules (unknown ids raise an error) |
| `include_tags: ["volume"]` | Rules sharing any tag (used when `include_rules` is empty or `["*"]`) |
| *(neither)* | All enabled rules |
| `exclude_rules` | Removed last |
| `overrides` | `{RULE_ID: {"columns": [...], "params": {...}}}` to set key columns or tune thresholds |
| `where_clause` | Scan only a slice, e.g. yesterday's partition |

## Scorecard

Weighted quality score per dimension, rolled up from every check in a run:

```python
sc = result.scorecard()                  # this run; also scorecard(pipeline="x") / scorecard(table="a.b.c")
print(sc)                                # aligned text
displayHTML(sc.to_html())                # Databricks notebook
sc.to_markdown(); sc.to_records()        # for docs / DataFrames
lc.scorecard(pipeline="orders_daily")    # latest stored run, from lakecheck_check_results
```

```
Dimension     Metric                        Weight  Target  Current  Score
Accuracy      % matching reference source      25%    >95%    92.0%   23.0
Completeness  % required fields populated      20%    >98%    96.0%   19.2
Consistency   % agreement across systems       15%    >90%    85.0%   12.8
Timeliness    % records updated within SLA     15%    >95%    91.0%   13.7
Validity      % records passing all rules      15%    >98%    97.0%   14.6
Uniqueness    % unique entities                10%    >99%    98.0%    9.8
OVERALL                                       100%                    93.1
```

How the numbers are computed:

- **Check score (0-100).** Row-level checks (not null, regex, range, unique, ...) score
  `100 - fail %`. Table-level checks (freshness, row count, schema, anomalies, aggregates,
  reference matches) score 100 on pass and 0 on fail. Anomaly and drift checks score only once
  they have history or a baseline to judge against.
- **Current** = mean check score in the dimension, across the pipeline's tables. Row-level checks
  cost score even when they are within their `max_fail_pct` allowance, because the scorecard
  measures quality rather than rule compliance.
- **Score** = `weight x current / 100`, rounded half-up to 1 decimal. **OVERALL** = sum of the
  displayed dimension scores, so the table always adds up.
- **Target** is met when `current` satisfies the operator (`>95` means strictly above). The
  `target_met` field and the HTML view show it. `lakecheck_scorecard` stores it per run for trending.
- **No checks in a dimension** shows `n/a`; it is left out and the overall is rescaled over the
  dimensions that were scored, with a note. A dimension never counts as 0 for lack of data.
- Config errors and empty tables produce no score.

Weights, targets and metric labels live in
[scorecard.json](src/lakecheck/resources/scorecard.json). Pass your own with
`LakeCheck(..., scorecard_config="my_scorecard.json")`.

Limits to keep in mind:

- Timeliness is table-level by default: `FRESHNESS` / `FRESHNESS_AUTO` pass or fail on the newest
  timestamp. For the "% records updated within SLA" reading, configure `RECORD_FRESHNESS` on the
  timestamp column; it scores the share of records inside the SLA (use a `where_clause` to limit it to
  recent partitions, because old history will otherwise count as stale).
- A dimension is only as good as its rules. With no configured `ROW_COUNT_MATCH` or statistical
  rules, Accuracy has few or no checks and shows `n/a`. Treat the scorecard as covering what you
  have configured, not as an absolute measure.
- The rule-to-dimension mapping (for example `REFERENTIAL_INTEGRITY` as Consistency, `ROW_COUNT_MATCH`
  as Accuracy) is a judgement call. Change `dimension` in the rules JSON to suit your definitions.

## Anomaly detection

Each run stores row count and per-column null % in `lakecheck_metrics`. Today's value is flagged when
it is more than `z_threshold` (default 3) standard deviations from the mean of the last
`lookback_days` runs, once at least `min_history` (default 7) days exist. Noise floors
(`min_rel_diff`, `min_abs_diff`) stop a flat history from alerting on tiny changes. Same-day
re-runs don't pollute the baseline, because history only reads days before today. `schema_drift`
compares column names and types with the previous snapshot. New tables produce no anomalies until
enough history accumulates.

Example report query:

```sql
SELECT severity, table_name, column_name, rule_id, issue_type, message
FROM main.data_quality.lakecheck_issues
WHERE run_date = current_date()
ORDER BY array_position(array('critical','high','medium','low'), severity);
```

## Notes and limits

- `where_clause` and rule params come from admin-managed config and are interpolated into SQL.
  Table names are validated and string literals are escaped. Restrict write access to `lakecheck_pipeline_config`.
- The job principal needs `SELECT` on checked tables and `CREATE TABLE` / `MODIFY` on the DQ schema.
- Re-running `sync_rules()` overwrites rules with the same `rule_id` from the JSON. Treat JSON as
  the source of truth. Rules deleted from the JSON are not removed from the table.
- Requires a Databricks runtime with `count_if` and `timestampdiff` (DBR 11+); `VALID_DATE_STRING` needs DBR 14+.
- `CUSTOM_SQL` accepts a single `SELECT` / `WITH` statement only, but the query is still trusted config
  that runs with the job's permissions.
- A failing reference-table query (missing table, no access) is reported as an `EXECUTION_ERROR` for
  that rule only; the table's other checks still run.

## Development

```bash
pip install -e ".[dev]"
ruff check . && mypy && pytest --ignore=tests/integration --cov   # pure-Python, no Spark, < 1s
```

Package layout. Everything except `runner.py` and `store.py` is pure Python, with SQL executors injected,
so it is unit-tested without Spark:

| Module | Responsibility |
|---|---|
| `runner.py` | `LakeCheck` facade: argument validation, Spark execution, parallel tables |
| `store.py` | The six Delta tables: DDL, reads, MERGE / append writes |
| `engine.py` | One table: plan probes, run the single scan, evaluate results |
| `checks.py` | Check catalogue: SQL builders (row conditions, aggregates, side queries) and evaluators |
| `params.py` | Declarative param spec per check and `validate_params()` |
| `rules.py` / `overrides.py` | Rule model and selection; expanding overrides into rule instances |
| `config_validation.py` | Pipeline config validation with suggestions |
| `rowlevel.py` | `split()` / `apply_rules()` SQL |
| `anomaly.py`, `scorecard.py`, `profiler.py` | z-score detection, weighted scorecard, rule suggestions |
| `models.py`, `errors.py`, `sql.py` | Result records, exceptions, quoting helpers |
| `cli.py` | `lakecheck validate / rules / checks` |

Adding a check: add its SQL builder to the right family in `checks.py`, an evaluator if it is not a
row-count check, and its params to `SPECS` in `params.py`. `tests/test_validation.py` fails if a check
has no param spec.

Integration tests run the real `LakeCheck` class on local Spark with Delta, with ANSI mode off and
on, and assert exact failure counts on deliberately dirty data. They need Java 11 or 17 and are skipped
automatically when pyspark is missing:

```bash
pip install -e ".[integration]"      # pyspark 3.5.3 + delta-spark 3.2 (delta 3.2 fails on pyspark 3.5.10)
pytest tests/integration           # about 2 minutes; Delta jars are downloaded on first run
```

They cover `store.py`, `runner.py`, the profiler and `split()` against real SQL. They do not cover
Databricks-specific behaviour (Unity Catalog permissions, serverless, Photon).
