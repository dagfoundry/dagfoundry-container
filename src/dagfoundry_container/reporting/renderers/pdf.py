"""PDF report renderer via HTML-to-PDF (optional weasyprint dependency, loaded lazily)."""

import importlib
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ...errors import RuntimeFailure
from ..contracts import PdfReportFormat, ReportFormatConfig
from ..ports import MappedReport, ReportArtifact
from .html import render_html_document

WeasyPrintLoader = Callable[[], Any]


def _load_weasyprint() -> Any:
    try:
        return importlib.import_module("weasyprint")
    except (ImportError, OSError) as exc:  # OSError: a system library is missing.
        raise RuntimeFailure("component_unavailable") from exc


@dataclass(frozen=True)
class PdfReportRenderer:
    loader: WeasyPrintLoader = _load_weasyprint

    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact:
        if not isinstance(fmt, PdfReportFormat):
            raise RuntimeFailure("invalid_request")
        weasyprint = self.loader()
        doc = render_html_document(report, title=fmt.title, subtitle=fmt.subtitle)
        pdf_bytes: bytes = weasyprint.HTML(string=doc).write_pdf()
        return ReportArtifact(
            filename=filename,
            content=pdf_bytes,
            mime_type="application/pdf",
            rows=len(report.formatted_rows),
        )


def create() -> PdfReportRenderer:
    return PdfReportRenderer()
