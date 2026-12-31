"""lakecheck: schema-driven data quality checks for Databricks."""
from .anomaly import detect as detect_anomaly
from .errors import ConfigError, LakeCheckError
from .models import CheckResult, Issue, Metric
from .params import validate_params
from .profiler import ProfileOptions, ProfileResult
from .rules import Rule, load_rules_json, select_rules
from .runner import LakeCheck, RunResult
from .scorecard import DimensionSpec, Scorecard, build_scorecard, load_scorecard_config

__all__ = ["LakeCheck", "LakeCheckError", "ConfigError", "RunResult", "Issue", "CheckResult", "Metric",
           "Rule", "load_rules_json", "select_rules", "validate_params", "detect_anomaly", "Scorecard",
           "DimensionSpec", "build_scorecard", "load_scorecard_config", "ProfileOptions", "ProfileResult"]
__version__ = "0.1.0"
