"""Pure-Python anomaly detection (no Spark dependency)."""
from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from typing import Optional, Sequence


@dataclass(frozen=True)
class AnomalyResult:
    is_anomaly: bool
    mean: Optional[float] = None
    std: Optional[float] = None
    z: Optional[float] = None
    n_history: int = 0


def detect(
    value: Optional[float],
    history: Sequence[float],
    z_threshold: float = 3.0,
    min_history: int = 7,
    min_abs_diff: float = 0.0,
    min_rel_diff: float = 0.0,
    direction: str = "both",  # both | high | low
) -> AnomalyResult:
    """Flag `value` if it is > z_threshold std-devs from the history mean.

    Guards against noisy flags: needs `min_history` points, and the absolute deviation
    must exceed both `min_abs_diff` and `min_rel_diff * |mean|`. A flat history
    (std == 0) therefore only alerts when the deviation clears those floors.
    """
    hist = [float(h) for h in history if h is not None]
    n = len(hist)
    if value is None or n < max(min_history, 2):
        return AnomalyResult(False, n_history=n)

    mean = statistics.fmean(hist)
    std = statistics.pstdev(hist)
    diff = float(value) - mean

    if abs(diff) <= max(min_abs_diff, min_rel_diff * abs(mean)) or diff == 0:
        return AnomalyResult(False, mean, std, 0.0, n)

    z = diff / std if std > 0 else math.copysign(math.inf, diff)
    if direction == "high" and z < 0:
        return AnomalyResult(False, mean, std, z, n)
    if direction == "low" and z > 0:
        return AnomalyResult(False, mean, std, z, n)
    return AnomalyResult(abs(z) > z_threshold, mean, std, z, n)
