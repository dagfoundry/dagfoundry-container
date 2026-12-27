"""Interfaces for streaming file-to-record decoders."""

from collections.abc import Iterator
from typing import Protocol

from ..ports import Row


class RecordDecoder(Protocol):
    """Decode a raw byte stream into normalized Row dictionaries."""

    def decode(self, chunks: Iterator[bytes]) -> Iterator[Row]: ...
