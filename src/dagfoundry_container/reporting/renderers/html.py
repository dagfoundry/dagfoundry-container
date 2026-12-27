"""Clean, escaped, styled HTML table report renderer (also used by PDF renderer)."""

import html

from ...errors import RuntimeFailure
from ..contracts import HtmlReportFormat, PdfReportFormat, ReportFormatConfig
from ..ports import MappedReport, ReportArtifact

_STYLE = (
    "body{font-family:system-ui,-apple-system,sans-serif;margin:24px;color:#1f2937}"
    "h1{margin:0 0 4px;font-size:20px}"
    "p.subtitle{margin:0 0 16px;color:#6b7280;font-size:13px}"
    "table{border-collapse:collapse;width:100%;font-size:13px}"
    "th,td{border:1px solid #d1d5db;padding:6px 10px;text-align:left}"
    "th{background:#f3f4f6;font-weight:600}"
    "tr:nth-child(even) td{background:#f9fafb}"
    "tfoot td{font-weight:600;background:#eef2ff}"
)


def render_html_document(report: MappedReport, *, title: str, subtitle: str | None = None) -> str:
    parts = [
        "<!DOCTYPE html><html><head><meta charset='utf-8'>",
        f"<title>{html.escape(title)}</title>",
        f"<style>{_STYLE}</style></head><body>",
        f"<h1>{html.escape(title)}</h1>",
    ]
    if subtitle:
        parts.append(f"<p class='subtitle'>{html.escape(subtitle)}</p>")
    parts.append("<table><thead><tr>")
    for header in report.headers:
        parts.append(f"<th>{html.escape(header)}</th>")
    parts.append("</tr></thead><tbody>")
    for row in report.formatted_rows:
        parts.append("<tr>")
        for cell in row:
            parts.append(f"<td>{html.escape(cell)}</td>")
        parts.append("</tr>")
    parts.append("</tbody>")
    if report.summary_row is not None:
        parts.append("<tfoot><tr>")
        for cell in report.summary_row:
            parts.append(f"<td>{html.escape(cell)}</td>")
        parts.append("</tr></tfoot>")
    parts.append("</table></body></html>")
    return "".join(parts)


class HtmlReportRenderer:
    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact:
        if not isinstance(fmt, (HtmlReportFormat, PdfReportFormat)):
            raise RuntimeFailure("invalid_request")
        doc = render_html_document(report, title=fmt.title, subtitle=fmt.subtitle)
        return ReportArtifact(
            filename=filename,
            content=doc.encode("utf-8"),
            mime_type="text/html",
            rows=len(report.formatted_rows),
        )


def create() -> HtmlReportRenderer:
    return HtmlReportRenderer()
