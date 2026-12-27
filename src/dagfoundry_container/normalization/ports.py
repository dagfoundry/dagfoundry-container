"""Row normalization protocol."""

from typing import Protocol

from ..ports import Row


class RowNormalizer(Protocol):
    """Transform a single row dictionary into its normalized form."""

    def apply(self, row: Row) -> Row: ...
