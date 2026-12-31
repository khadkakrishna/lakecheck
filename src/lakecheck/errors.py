"""Exceptions raised by lakecheck."""
from __future__ import annotations

from typing import List, Optional, Sequence


class LakeCheckError(Exception):
    """Raised by RunResult.raise_if() when issues at/above a severity exist."""


class ConfigError(ValueError):
    """Invalid rules, pipeline config or overrides. Carries every problem found, not just the first.

    Subclasses ValueError, so existing `except ValueError` handlers keep working.
    """

    def __init__(self, what: str, errors: Sequence[str], warnings: Optional[Sequence[str]] = None):
        self.what = what
        self.errors: List[str] = list(errors)
        self.warnings: List[str] = list(warnings or [])
        super().__init__(f"Invalid {what}: {len(self.errors)} problem(s)\n  - " + "\n  - ".join(self.errors))
