"""Driver-free file normalization and format contracts."""

from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..primitives import Contract

Name = Annotated[str, Field(min_length=1)]
Compression = Literal["none", "gzip", "bz2"]


class JsonlFormat(Contract):
    kind: Literal["jsonl"] = "jsonl"


class DelimitedFormat(Contract):
    kind: Literal["delimited"] = "delimited"
    delimiter: str = Field(default=",", min_length=1, max_length=1)
    quotechar: str = Field(default='"', min_length=1, max_length=1)
    has_header: bool = True
    columns: list[Name] | None = None
    strip_headers: bool = True
    skip_empty_lines: bool = True

    @model_validator(mode="after")
    def validate_header_or_columns(self) -> Self:
        if not self.has_header and not self.columns:
            raise ValueError("Provide 'columns' when 'has_header' is False")
        return self


class JsonFormat(Contract):
    kind: Literal["json"] = "json"
    records_path: list[Name] = Field(default_factory=list)


class FixedWidthField(Contract):
    name: Name
    start: int = Field(ge=0)
    width: int = Field(ge=1)
    strip: bool = True


class FixedWidthFormat(Contract):
    kind: Literal["fixed_width"] = "fixed_width"
    fields: list[FixedWidthField] = Field(min_length=1, max_length=256)
    skip_empty_lines: bool = True


FileFormatConfig = Annotated[
    JsonlFormat | DelimitedFormat | JsonFormat | FixedWidthFormat,
    Field(discriminator="kind"),
]


class FileNormalizationConfig(Contract):
    compression: Compression = "none"
    encoding: Name = "utf-8"
    skip_rows: int = Field(default=0, ge=0, le=10_000)
    format: FileFormatConfig = Field(default_factory=JsonlFormat)
