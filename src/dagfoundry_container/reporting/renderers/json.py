"""JSON and JSONL report renderers."""

import json

from ...errors import RuntimeFailure
from ..contracts import JsonlReportFormat, JsonReportFormat, ReportFormatConfig
from ..ports import MappedReport, ReportArtifact


class JsonReportRenderer:
    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact:
        if isinstance(fmt, JsonlReportFormat):
            lines = [
                json.dumps(row, allow_nan=False, separators=(",", ":")) for row in report.raw_rows
            ]
            content = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
            return ReportArtifact(
                filename=filename,
                content=content,
                mime_type="application/x-ndjson",
                rows=len(report.raw_rows),
            )
        if isinstance(fmt, JsonReportFormat):
            payload: object = (
                {fmt.root_key: list(report.raw_rows)} if fmt.root_key else list(report.raw_rows)
            )
            content = json.dumps(payload, allow_nan=False, indent=fmt.indent).encode("utf-8")
            return ReportArtifact(
                filename=filename,
                content=content,
                mime_type="application/json",
                rows=len(report.raw_rows),
            )
        raise RuntimeFailure("invalid_request")


def create() -> JsonReportRenderer:
    return JsonReportRenderer()
