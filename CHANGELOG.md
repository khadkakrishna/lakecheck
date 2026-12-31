# Changelog

All notable changes to this project are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow [SemVer](https://semver.org/).

## [Unreleased]

### Added
- Packaging metadata (readme, license, classifiers, extras, URLs), `py.typed` marker, CI workflows.
- Param validation: every check declares its params (`params.py`); unknown names, wrong types, out-of-range
  values, invalid choices, missing required params and `min > max` are reported by `sync_pipelines()`,
  `run(overrides=...)`, `split()` and, for stored config, as a per-rule `CONFIG_ERROR`.
- Rule-definition validation: unknown rule / `applies_to` keys, unknown data types, regexes that don't
  compile; all problems in a rules file are reported together.
- `ConfigError` (a `ValueError`) carrying `.errors` / `.warnings`; `LakeCheck.validate_config()`.
- `lakecheck` CLI (no Spark): `validate`, `rules`, `checks`.
- Checks `luhn`, `valid_json`, `missing_periods` and rules `CARD_NUMBER_LUHN` (auto), `VALID_JSON` (auto),
  `NO_MISSING_PERIODS`.
- CI: mypy, wider ruff rule set, coverage gate, CLI validation of the example config, integration job
  on local Spark + Delta.

### Changed
- `run()` validates `max_parallelism`, table names, tags and rule ids up front instead of reporting one
  `EXECUTION_ERROR` per table. `RunResult.count()` / `raise_if()` and `split(fail_on=)` reject unknown
  severities with a clear message.
- Ad-hoc `run(overrides=...)` / `split(overrides=...)` raise on invalid params (previously a per-rule
  `CONFIG_ERROR` at run time, or silently ignored for unknown names).
- Pipelines selecting `include_rules: ["*"]` pick up the two new auto rules on name-matching columns.
- Restructure: result records in `models.py`, quoting in `sql.py`, override expansion shared by the
  engine and `split()` in `overrides.py`, the engine split into plan / execute / evaluate with a
  dispatch table for derived checks. Old import paths (`lakecheck.engine.Issue`,
  `lakecheck.checks.quote_table`, `lakecheck.runner.LakeCheckError`, ...) still work.

### Fixed
- Anomaly `lookback_days` above 90 was silently capped by the 90-day history read; the window now
  covers the longest lookback in use.
- `"tags": "pii"` in a rules file became `["p", "i", "i"]`; non-list tags are now an error.
- `integration` extra pinned to pyspark 3.5.3: delta-spark 3.2 fails on the latest 3.5 patch.

## [0.1.0]

### Added
- Initial release: schema-driven rules, anomaly detection, scorecard, profiler.
