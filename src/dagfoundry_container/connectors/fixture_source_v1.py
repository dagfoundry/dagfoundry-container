"""A repeatable customer snapshot for the ingestion pilot."""

from collections.abc import Generator, Iterator
from dataclasses import dataclass
from pathlib import Path

from dagfoundry_container.contracts import DatabaseExtractArgs, Empty
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Row


class FixtureSource:
    def read(self, table: str) -> Iterator[Row]:
        if table not in ("customers", "customers_invalid"):
            raise RuntimeFailure("forbidden_table")

        for number in range(1, 101):
            invalid = table == "customers_invalid" and number == 100
            yield {
                "customer_id": None if invalid else number,
                "name": f"Customer {number:03d}",
                "email": f"customer{number:03d}@example.invalid",
            }


def create(root: Path) -> FixtureSource:
    """The synthetic snapshot needs no filesystem access."""
    return FixtureSource()


@dataclass(frozen=True)
class FixtureExtractor:
    settings: Empty
    arguments: DatabaseExtractArgs

    def extract(self) -> Generator[Row, None, None]:
        if self.arguments.table is None:
            raise RuntimeFailure("forbidden_table")
        yield from FixtureSource().read(self.arguments.table)
