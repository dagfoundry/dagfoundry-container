"""Excel (.xlsx) report renderer (optional openpyxl dependency, loaded lazily)."""

import importlib
import io
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ...errors import RuntimeFailure
from ..contracts import ExcelReportFormat, ReportFormatConfig
from ..ports import MappedReport, ReportArtifact

OpenpyxlLoader = Callable[[], Any]


def _load_openpyxl() -> Any:
    try:
        return importlib.import_module("openpyxl")
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc


@dataclass(frozen=True)
class ExcelReportRenderer:
    loader: OpenpyxlLoader = _load_openpyxl

    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact:
        if not isinstance(fmt, ExcelReportFormat):
            raise RuntimeFailure("invalid_request")
        openpyxl = self.loader()
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = fmt.sheet_name
        ws.append(list(report.headers))
        for row in report.formatted_rows:
            ws.append(list(row))
        if report.summary_row is not None:
            ws.append(list(report.summary_row))
        if fmt.freeze_header:
            ws.freeze_panes = "A2"
        buf = io.BytesIO()
        wb.save(buf)
        return ReportArtifact(
            filename=filename,
            content=buf.getvalue(),
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            rows=len(report.formatted_rows),
        )


def create() -> ExcelReportRenderer:
    return ExcelReportRenderer()
