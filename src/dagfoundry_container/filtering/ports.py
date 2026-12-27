"""Row predicate protocol for streaming filtering."""

from typing import Protocol

from ..ports import Row


class RowPredicate(Protocol):
    """Evaluate whether a single row matches a filter condition."""

    def matches(self, row: Row) -> bool: ...
