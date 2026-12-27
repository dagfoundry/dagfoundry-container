"""Validation engine interfaces. Never imports optional dataframe/SQL engines."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Protocol

from ..ports import Row
from .contracts import Check


@dataclass(frozen=True)
class ValidationSummary:
    rows_checked: int
    checks_run: int


class ValidationEngine(Protocol):
    """Execute declarative quality checks over a stream of rows."""

    def validate(self, rows: Iterable[Row], checks: Sequence[Check]) -> ValidationSummary: ...
