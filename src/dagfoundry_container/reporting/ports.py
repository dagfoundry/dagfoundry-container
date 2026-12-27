"""Provider-agnostic report table, artifact, and renderer protocols."""

from dataclasses import dataclass
from typing import Protocol

from .contracts import ReportColumn, ReportDeliverSpec, ReportFormatConfig


@dataclass(frozen=True)
class MappedReport:
    """Mapped, sorted, and formatted tabular data ready for any ReportRenderer."""

    columns: tuple[ReportColumn, ...]
    headers: tuple[str, ...]
    raw_rows: tuple[dict[str, object], ...]
    formatted_rows: tuple[tuple[str, ...], ...]
    summary_row: tuple[str, ...] | None = None


@dataclass(frozen=True)
class ReportArtifact:
    filename: str
    content: bytes
    mime_type: str
    rows: int


class ReportRenderer(Protocol):
    """Render a MappedReport into a binary ReportArtifact."""

    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact: ...


class ReportDeliverer(Protocol):
    """Deliver a rendered ReportArtifact to a configured destination."""

    def deliver(self, artifact: ReportArtifact, spec: ReportDeliverSpec) -> bool:
        """Return True if delivered/written, False if skipped (e.g. overwrite=False)."""
        ...
