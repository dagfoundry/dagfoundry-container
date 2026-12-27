"""High-level facade combining ReportMapper and pluggable ReportRendererFactory."""

from collections.abc import Iterable
from dataclasses import dataclass, field

from ..ports import Row
from .contracts import ReportSpec
from .mapper import map_report
from .ports import ReportArtifact
from .registry import DefaultReportRendererFactory, ReportRendererFactory


@dataclass(frozen=True)
class ReportGenerator:
    renderers: ReportRendererFactory = field(default_factory=DefaultReportRendererFactory)

    def generate(self, rows: Iterable[Row], spec: ReportSpec) -> ReportArtifact:
        mapped = map_report(rows, spec)
        renderer = self.renderers.create(spec.format.kind)
        return renderer.render(mapped, spec.filename, spec.format)
