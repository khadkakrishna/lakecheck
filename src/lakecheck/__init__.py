"""lakecheck: schema-driven data quality checks for Databricks."""
from .anomaly import detect as detect_anomaly
from .rules import Rule, load_rules_json, select_rules
from .scorecard import DimensionSpec, Scorecard, build_scorecard, load_scorecard_config
from .profiler import ProfileOptions, ProfileResult
from .runner import LakeCheck, LakeCheckError, RunResult

__all__ = ["LakeCheck", "LakeCheckError", "RunResult", "Rule", "load_rules_json",
           "select_rules", "detect_anomaly", "Scorecard", "DimensionSpec", "build_scorecard",
           "load_scorecard_config", "ProfileOptions", "ProfileResult"]
__version__ = "0.1.0"
