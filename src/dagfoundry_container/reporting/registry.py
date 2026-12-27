"""Lazy registry mapping report format kinds to ReportRenderer implementations."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol, cast

from ..dispatch import resolve
from ..errors import RuntimeFailure
from .ports import ReportRenderer

RENDERERS: dict[str, str] = {
    "delimited": "dagfoundry_container.reporting.renderers.delimited:create",
    "json": "dagfoundry_container.reporting.renderers.json:create",
    "jsonl": "dagfoundry_container.reporting.renderers.json:create",
    "fixed_width": "dagfoundry_container.reporting.renderers.fixed_width:create",
    "html": "dagfoundry_container.reporting.renderers.html:create",
    "excel": "dagfoundry_container.reporting.renderers.excel:create",
    "pdf": "dagfoundry_container.reporting.renderers.pdf:create",
}


class ReportRendererFactory(Protocol):
    def create(self, kind: str) -> ReportRenderer: ...


@dataclass(frozen=True)
class DefaultReportRendererFactory:
    renderers: Mapping[str, str] = field(default_factory=lambda: RENDERERS)

    def create(self, kind: str) -> ReportRenderer:
        target = self.renderers.get(kind)
        if target is None:
            raise RuntimeFailure("invalid_request")
        factory = resolve(target)
        return cast(ReportRenderer, factory())
