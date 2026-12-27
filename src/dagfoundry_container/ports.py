"""Data plane contracts. Adapters must consume input fully before publishing."""

from collections.abc import Generator, Iterable, Iterator
from dataclasses import dataclass
from typing import Literal, Protocol

Row = dict[str, object]
WriteMode = Literal["append", "replace"]


@dataclass(frozen=True)
class Commit:
    """The logical write identity and its immutable input fingerprint."""

    key: str
    fingerprint: str


@dataclass(frozen=True)
class Dataset:
    manifest: str
    rows: int
    reused: bool = False


@dataclass(frozen=True)
class Receipt:
    key: str
    rows: int
    reused: bool = False


class Extractor(Protocol):
    """Open the source on first iteration and release it on close."""

    def extract(self) -> Generator[Row, None, None]: ...


class Target(Protocol):
    def write(
        self,
        table: str,
        commit: Commit,
        rows: Iterable[Row],
        *,
        mode: WriteMode = "append",
        database: str | None = None,
    ) -> Receipt: ...


class DatasetStore(Protocol):
    def publish(self, commit: Commit, rows: Iterable[Row]) -> Dataset: ...

    def read(self, manifest: str) -> Iterator[Row]: ...
