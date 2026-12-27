"""CSV / TSV / custom-delimited report renderer."""

import csv
import io

from ...errors import RuntimeFailure
from ..contracts import DelimitedReportFormat, ReportFormatConfig
from ..ports import MappedReport, ReportArtifact


class DelimitedRenderer:
    def render(
        self,
        report: MappedReport,
        filename: str,
        fmt: ReportFormatConfig,
    ) -> ReportArtifact:
        if not isinstance(fmt, DelimitedReportFormat):
            raise RuntimeFailure("invalid_request")
        buf = io.StringIO()
        writer = csv.writer(
            buf,
            delimiter=fmt.delimiter,
            quotechar=fmt.quotechar,
            lineterminator=fmt.line_ending,
        )
        if fmt.include_header:
            writer.writerow(report.headers)
        for row in report.formatted_rows:
            writer.writerow(row)
        if report.summary_row is not None:
            writer.writerow(report.summary_row)

        try:
            content = buf.getvalue().encode(fmt.encoding)
        except (LookupError, UnicodeEncodeError) as exc:
            raise RuntimeFailure("report_format_failed") from exc
        if fmt.bom and fmt.encoding.lower().replace("-", "") == "utf8":
            content = b"\xef\xbb\xbf" + content

        mime = "text/tab-separated-values" if fmt.delimiter == "\t" else "text/csv"
        return ReportArtifact(
            filename=filename,
            content=content,
            mime_type=mime,
            rows=len(report.formatted_rows),
        )


def create() -> DelimitedRenderer:
    return DelimitedRenderer()
