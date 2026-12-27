"""Streaming decompression, encoding/line normalization, and pluggable record decoders."""

import bz2
import codecs
import csv
import json
import zlib
from collections.abc import Iterator
from dataclasses import dataclass

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import (
    Compression,
    DelimitedFormat,
    FileNormalizationConfig,
    FixedWidthFormat,
    JsonFormat,
    JsonlFormat,
)

MAX_LINE_BYTES = 8 * 1024 * 1024
MAX_JSON_BYTES = 16 * 1024 * 1024


def _decompress(chunks: Iterator[bytes], compression: Compression) -> Iterator[bytes]:
    if compression == "none":
        yield from chunks
        return
    if compression == "gzip":
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        try:
            for chunk in chunks:
                if chunk:
                    out = decompressor.decompress(chunk)
                    if out:
                        yield out
            tail = decompressor.flush()
            if tail:
                yield tail
        except zlib.error as exc:
            raise RuntimeFailure("invalid_source_data") from exc
        return
    if compression == "bz2":
        bz = bz2.BZ2Decompressor()
        try:
            for chunk in chunks:
                if chunk:
                    out = bz.decompress(chunk)
                    if out:
                        yield out
        except OSError as exc:
            raise RuntimeFailure("invalid_source_data") from exc
        return
    raise RuntimeFailure("invalid_source_config")


def _iter_normalized_lines(
    chunks: Iterator[bytes],
    *,
    encoding: str,
    skip_rows: int,
    max_line_bytes: int,
) -> Iterator[str]:
    try:
        decoder = codecs.getincrementaldecoder(encoding)()
    except LookupError as exc:
        raise RuntimeFailure("invalid_source_config") from exc

    pending = ""
    skipped = 0
    try:
        for chunk in chunks:
            text = decoder.decode(chunk, final=False)
            if not text:
                continue
            text = text.replace("\r\n", "\n").replace("\r", "\n")
            parts = (pending + text).split("\n")
            pending = parts.pop()
            if len(pending.encode("utf-8")) > max_line_bytes:
                raise RuntimeFailure("source_row_too_large")
            for line in parts:
                if len(line.encode("utf-8")) > max_line_bytes:
                    raise RuntimeFailure("source_row_too_large")
                if skipped < skip_rows:
                    skipped += 1
                    continue
                yield line
        tail = decoder.decode(b"", final=True).replace("\r\n", "\n").replace("\r", "\n")
        final_text = pending + tail
        if final_text:
            for line in final_text.split("\n"):
                if len(line.encode("utf-8")) > max_line_bytes:
                    raise RuntimeFailure("source_row_too_large")
                if skipped < skip_rows:
                    skipped += 1
                    continue
                yield line
    except UnicodeDecodeError as exc:
        raise RuntimeFailure("invalid_source_data") from exc


def _parse_json_row(line: str) -> Row:
    try:
        row = json.loads(line)
    except (ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_source_data") from exc
    if not isinstance(row, dict):
        raise RuntimeFailure("invalid_source_data")
    return row


@dataclass(frozen=True)
class JsonlDecoder:
    config: FileNormalizationConfig
    fmt: JsonlFormat
    max_line_bytes: int = MAX_LINE_BYTES

    def decode(self, chunks: Iterator[bytes]) -> Iterator[Row]:
        decompressed = _decompress(chunks, self.config.compression)
        lines = _iter_normalized_lines(
            decompressed,
            encoding=self.config.encoding,
            skip_rows=self.config.skip_rows,
            max_line_bytes=self.max_line_bytes,
        )
        for line in lines:
            yield _parse_json_row(line)


@dataclass(frozen=True)
class DelimitedDecoder:
    config: FileNormalizationConfig
    fmt: DelimitedFormat
    max_line_bytes: int = MAX_LINE_BYTES

    def decode(self, chunks: Iterator[bytes]) -> Iterator[Row]:
        decompressed = _decompress(chunks, self.config.compression)
        lines = _iter_normalized_lines(
            decompressed,
            encoding=self.config.encoding,
            skip_rows=self.config.skip_rows,
            max_line_bytes=self.max_line_bytes,
        )
        reader = csv.reader(
            lines,
            delimiter=self.fmt.delimiter,
            quotechar=self.fmt.quotechar,
        )
        headers: list[str] | None = list(self.fmt.columns) if self.fmt.columns else None
        if self.fmt.has_header:
            for raw_header in reader:
                if self.fmt.skip_empty_lines and not any(cell.strip() for cell in raw_header):
                    continue
                if headers is None:
                    headers = [
                        cell.strip() if self.fmt.strip_headers else cell for cell in raw_header
                    ]
                break
        if not headers or any(not name for name in headers) or len(set(headers)) != len(headers):
            raise RuntimeFailure("invalid_source_data")

        width = len(headers)
        for values in reader:
            if self.fmt.skip_empty_lines and not any(cell.strip() for cell in values):
                continue
            if len(values) > width:
                raise RuntimeFailure("invalid_source_data")
            padded: list[object] = [*values, *([None] * (width - len(values)))]
            yield dict(zip(headers, padded, strict=True))


@dataclass(frozen=True)
class JsonDecoder:
    config: FileNormalizationConfig
    fmt: JsonFormat
    max_json_bytes: int = MAX_JSON_BYTES

    def decode(self, chunks: Iterator[bytes]) -> Iterator[Row]:
        decompressed = _decompress(chunks, self.config.compression)
        buffer = bytearray()
        for chunk in decompressed:
            if len(buffer) + len(chunk) > self.max_json_bytes:
                raise RuntimeFailure("source_page_too_large")
            buffer.extend(chunk)
        try:
            text = buffer.decode(self.config.encoding)
            data: object = json.loads(text)
        except (LookupError, UnicodeDecodeError, ValueError, RecursionError) as exc:
            raise RuntimeFailure("invalid_source_data") from exc

        for key in self.fmt.records_path:
            if not isinstance(data, dict) or key not in data:
                raise RuntimeFailure("invalid_source_data")
            data = data[key]

        if not isinstance(data, list):
            raise RuntimeFailure("invalid_source_data")
        for item in data:
            if not isinstance(item, dict):
                raise RuntimeFailure("invalid_source_data")
            yield item


@dataclass(frozen=True)
class FixedWidthDecoder:
    config: FileNormalizationConfig
    fmt: FixedWidthFormat
    max_line_bytes: int = MAX_LINE_BYTES

    def decode(self, chunks: Iterator[bytes]) -> Iterator[Row]:
        decompressed = _decompress(chunks, self.config.compression)
        lines = _iter_normalized_lines(
            decompressed,
            encoding=self.config.encoding,
            skip_rows=self.config.skip_rows,
            max_line_bytes=self.max_line_bytes,
        )
        for line in lines:
            if self.fmt.skip_empty_lines and not line.strip():
                continue
            row: Row = {}
            for spec in self.fmt.fields:
                raw = line[spec.start : spec.start + spec.width]
                row[spec.name] = raw.strip() if spec.strip else raw
            yield row
