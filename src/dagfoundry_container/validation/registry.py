"""Lazy registry for switchable validation engines."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol, cast

from ..dispatch import resolve
from ..errors import RuntimeFailure
from .ports import ValidationEngine

ENGINES: dict[str, str] = {
    "python": "dagfoundry_container.validation.engines.python:create",
    "duckdb": "dagfoundry_container.validation.engines.duckdb:create",
    "polars": "dagfoundry_container.validation.engines.polars:create",
}


class ValidationEngineFactory(Protocol):
    def create(self, engine: str) -> ValidationEngine: ...


@dataclass(frozen=True)
class DefaultValidationEngineFactory:
    engines: Mapping[str, str] = field(default_factory=lambda: ENGINES)

    def create(self, engine: str) -> ValidationEngine:
        target = self.engines.get(engine)
        if target is None:
            raise RuntimeFailure("invalid_request")
        factory = resolve(target)
        return cast(ValidationEngine, factory())
