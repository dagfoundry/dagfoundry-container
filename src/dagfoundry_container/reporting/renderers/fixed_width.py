"""Fixed-width flat-file report renderer for banking, ERP, and legacy partner feeds."""

from ...errors import RuntimeFailure
from ..contracts import FixedWidthReportFormat, ReportFormatConfig
from ..ports import MappedReport, ReportArtifact


def _pad_header(header: str, width: int, align: str) -> str:
    if len(header) > width:
        return header[:width]
    return header.rjust(width) if align == "right" else header.ljust(width)


class FixedWidthRenderer:
    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact:
        if not isinstance(fmt, FixedWidthReportFormat):
            raise RuntimeFailure("invalid_request")
        widths: list[int] = []
        for col in report.columns:
            if col.format.width is None:
                raise RuntimeFailure("invalid_request")
            widths.append(col.format.width)

        lines: list[str] = []
        if fmt.include_header:
            lines.append(
                "".join(
                    _pad_header(col.header, width, col.format.align)
                    for col, width in zip(report.columns, widths, strict=True)
                )
            )
        for row in report.formatted_rows:
            lines.append("".join(row))
        if report.summary_row is not None:
            lines.append(
                "".join(
                    _pad_header(cell, width, col.format.align)
                    for cell, col, width in zip(
                        report.summary_row, report.columns, widths, strict=True
                    )
                )
            )

        body = fmt.line_ending.join(lines) + (fmt.line_ending if lines else "")
        return ReportArtifact(
            filename=filename,
            content=body.encode("utf-8"),
            mime_type="text/plain",
            rows=len(report.formatted_rows),
        )


def create() -> FixedWidthRenderer:
    return FixedWidthRenderer()
