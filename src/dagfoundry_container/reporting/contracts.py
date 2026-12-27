"""Driver-free declarative report mapping and output format contracts."""

from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from ..cloud_storage.contracts import CloudStorageConfig
from ..email.contracts import EmailAddress, EmailTransportConfig
from ..primitives import Column, Contract
from ..sftp.contracts import SftpConnectionConfig

Name = Annotated[str, Field(min_length=1)]
SafeFilename = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]
ScalarValue = str | int | float | bool
AlignMode = Literal["left", "right"]
AggregateOp = Literal["sum", "count", "avg", "min", "max"]
LineEnding = Literal["\n", "\r\n"]


class ColumnFormat(Contract):
    decimals: int | None = Field(default=None, ge=0, le=12)
    thousands_sep: bool = False
    prefix: str = ""
    suffix: str = ""
    date_format: str | None = Field(default=None, min_length=1, max_length=64)
    true_label: str = "true"
    false_label: str = "false"
    null_label: str = ""
    width: int | None = Field(default=None, ge=1, le=512)
    align: AlignMode = "left"
    pad_char: str = Field(default=" ", min_length=1, max_length=1)


class ReportColumn(Contract):
    source: Column | None = None
    header: Name
    constant: ScalarValue | None = None
    default: ScalarValue | None = None
    format: ColumnFormat = Field(default_factory=ColumnFormat)


class SortKey(Contract):
    column: Column
    descending: bool = False


class SummaryAggregate(Contract):
    column: Name
    op: AggregateOp


class SummarySpec(Contract):
    label_column: Name | None = None
    label: str = "Total"
    aggregates: list[SummaryAggregate] = Field(min_length=1, max_length=64)


class DelimitedReportFormat(Contract):
    kind: Literal["delimited"] = "delimited"
    delimiter: str = Field(default=",", min_length=1, max_length=1)
    quotechar: str = Field(default='"', min_length=1, max_length=1)
    encoding: Name = "utf-8"
    bom: bool = False
    line_ending: LineEnding = "\n"
    include_header: bool = True


class JsonReportFormat(Contract):
    kind: Literal["json"] = "json"
    indent: int | None = Field(default=None, ge=0, le=8)
    root_key: Name | None = None


class JsonlReportFormat(Contract):
    kind: Literal["jsonl"] = "jsonl"


class FixedWidthReportFormat(Contract):
    kind: Literal["fixed_width"] = "fixed_width"
    include_header: bool = True
    line_ending: LineEnding = "\n"


class HtmlReportFormat(Contract):
    kind: Literal["html"] = "html"
    title: Name = "Report"
    subtitle: str | None = None


class ExcelReportFormat(Contract):
    kind: Literal["excel"] = "excel"
    sheet_name: Name = "Report"
    freeze_header: bool = True
    auto_width: bool = True


class PdfReportFormat(Contract):
    kind: Literal["pdf"] = "pdf"
    title: Name = "Report"
    subtitle: str | None = None


ReportFormatConfig = Annotated[
    DelimitedReportFormat
    | JsonReportFormat
    | JsonlReportFormat
    | FixedWidthReportFormat
    | HtmlReportFormat
    | ExcelReportFormat
    | PdfReportFormat,
    Field(discriminator="kind"),
]


class ReportSpec(Contract):
    filename: SafeFilename
    columns: list[ReportColumn] = Field(min_length=1, max_length=256)
    sort_by: list[SortKey] = Field(default_factory=list, max_length=16)
    summary: SummarySpec | None = None
    format: ReportFormatConfig = Field(default_factory=DelimitedReportFormat)


class CloudStorageDeliveryConfig(Contract):
    kind: Literal["cloud_storage"] = "cloud_storage"
    storage: CloudStorageConfig
    prefix: str = ""


class SftpDeliveryConfig(Contract):
    kind: Literal["sftp"] = "sftp"
    connection: SftpConnectionConfig
    directory: str = ""


class EmailDeliveryConfig(Contract):
    kind: Literal["email"] = "email"
    transport: EmailTransportConfig


ReportDeliveryConfig = Annotated[
    CloudStorageDeliveryConfig | SftpDeliveryConfig | EmailDeliveryConfig,
    Field(discriminator="kind"),
]


class EmailDeliveryArgs(Contract):
    to: list[EmailAddress] = Field(min_length=1, max_length=64)
    cc: list[EmailAddress] = Field(default_factory=list, max_length=64)
    bcc: list[EmailAddress] = Field(default_factory=list, max_length=64)
    reply_to: EmailAddress | None = None
    subject: str = Field(min_length=1, max_length=256)
    text_body: str | None = Field(default=None, max_length=65_536)
    html_body: str | None = Field(default=None, max_length=131_072)

    @field_validator("subject")
    @classmethod
    def reject_header_newlines(cls, value: str) -> str:
        if "\r" in value or "\n" in value:
            raise ValueError("Email subject cannot contain newlines")
        return value

    @model_validator(mode="after")
    def require_body(self) -> Self:
        if not self.text_body and not self.html_body:
            raise ValueError("Provide at least one of 'text_body' or 'html_body'")
        return self


class ReportDeliverSpec(Contract):
    path: str | None = Field(default=None, min_length=1, max_length=256)
    overwrite: bool = True
    email: EmailDeliveryArgs | None = None
