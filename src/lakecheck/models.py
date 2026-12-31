"""Result records produced by a run and persisted by the store. Pure Python."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

ISSUE_RULE_BREACH = "RULE_BREACH"
ISSUE_ANOMALY = "ANOMALY"
ISSUE_CONFIG_ERROR = "CONFIG_ERROR"
ISSUE_EXECUTION_ERROR = "EXECUTION_ERROR"
ISSUE_TYPES = (ISSUE_RULE_BREACH, ISSUE_ANOMALY, ISSUE_CONFIG_ERROR, ISSUE_EXECUTION_ERROR)


@dataclass
class Issue:
    """One row of lakecheck_issues: a rule breach, anomaly, config error or execution error."""
    run_id: str
    run_ts: datetime
    pipeline_name: str
    table_name: str
    column_name: Optional[str]
    rule_id: str
    rule_name: str
    check_type: str
    issue_type: str
    severity: str
    observed_value: Optional[float]
    expected: Optional[str]
    failed_count: Optional[int]
    total_count: Optional[int]
    message: str
    dimension: str = ""

    def asdict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class CheckResult:
    """One evaluated check (pass or fail). Feeds the scorecard; failures also become Issues."""
    run_id: str
    run_ts: datetime
    pipeline_name: str
    table_name: str
    column_name: Optional[str]
    rule_id: str
    dimension: str
    score: float  # 0-100 quality score: 100 - fail_pct for row-level checks, else 100 (pass) / 0 (fail)
    passed: bool


@dataclass
class Metric:
    """One row of lakecheck_metrics: the history that anomaly detection compares against."""
    run_id: str
    run_ts: datetime
    table_name: str
    column_name: str  # "" for table level
    metric: str
    value: Optional[float]
    value_str: Optional[str] = None


@dataclass
class History:
    """Prior-run metrics for one table, oldest -> newest, excluding today."""
    numeric: Dict[Tuple[str, str], List[float]] = field(default_factory=dict)  # (column, metric) -> values
    schema_signature: Optional[str] = None  # most recent previous signature


@dataclass
class RunContext:
    run_id: str
    run_ts: datetime
    pipeline_name: str
