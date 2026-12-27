"""Tests for file normalization (formats/) and data normalization (normalization/ + CLI)."""

import bz2
import gzip
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import pytest

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.cloud_storage.registry import DefaultObjectStoreFactory
from dagfoundry_container.contracts import Empty
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.extractors.contracts import S3Settings
from dagfoundry_container.extractors.object_storage import ObjectStorageExtractor
from dagfoundry_container.formats.contracts import (
    DelimitedFormat,
    FileNormalizationConfig,
    FixedWidthField,
    FixedWidthFormat,
    JsonFormat,
)
from dagfoundry_container.formats.registry import DefaultDecoderFactory
from dagfoundry_container.normalization.contracts import (
    CaseRule,
    CastRule,
    EmptyToNullRule,
    FillNullRule,
    FlattenRule,
    NormalizeColumnsRule,
    RegexReplaceRule,
    RenameRule,
    TrimRule,
)
from dagfoundry_container.normalization.pipeline import NormalizationPipeline
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"


def _chunked(data: bytes, size: int = 7) -> Iterator[bytes]:
    for idx in range(0, len(data), size):
        yield data[idx : idx + size]


def test_file_normalizer_gzip_bom_crlf_skip_rows_pipe_delimited():
    raw_text = (
        "\ufeff# Exported by legacy ERP\r\n"
        "# Generated 2026-01-01\r\n"
        " Customer ID | Full Name | Amount \r\n"
        "\r\n"
        " 101 | Alice Smith | $1,250.50 \r\n"
        " 102 | Bob Jones | N/A \r\n"
    )
    compressed = gzip.compress(raw_text.encode("utf-8"))
    cfg = FileNormalizationConfig(
        compression="gzip",
        encoding="utf-8-sig",
        skip_rows=2,
        format=DelimitedFormat(delimiter="|"),
    )
    decoder = DefaultDecoderFactory().create(cfg)
    rows = list(decoder.decode(_chunked(compressed)))
    assert rows == [
        {"Customer ID": " 101 ", "Full Name": " Alice Smith ", "Amount": " $1,250.50 "},
        {"Customer ID": " 102 ", "Full Name": " Bob Jones ", "Amount": " N/A "},
    ]


def test_file_normalizer_bz2_latin1_headerless_and_ragged():
    raw = "1;Café\r\n2;Naïve;extra_col_omitted\r\n"
    compressed = bz2.compress(raw.encode("latin-1"))
    cfg = FileNormalizationConfig(
        compression="bz2",
        encoding="latin-1",
        format=DelimitedFormat(delimiter=";", has_header=False, columns=["id", "name", "note"]),
    )
    decoder = DefaultDecoderFactory().create(cfg)
    rows = list(decoder.decode(_chunked(compressed)))
    assert rows == [
        {"id": "1", "name": "Café", "note": None},
        {"id": "2", "name": "Naïve", "note": "extra_col_omitted"},
    ]


def test_file_normalizer_json_nested_records():
    payload = json.dumps({"meta": {"count": 2}, "data": {"items": [{"id": 1}, {"id": 2}]}}).encode()
    cfg = FileNormalizationConfig(format=JsonFormat(records_path=["data", "items"]))
    decoder = DefaultDecoderFactory().create(cfg)
    assert list(decoder.decode(_chunked(payload))) == [{"id": 1}, {"id": 2}]


def test_file_normalizer_fixed_width():
    raw = b"0001Alice     0095\r\n0002Bob       0070\r\n"
    cfg = FileNormalizationConfig(
        format=FixedWidthFormat(
            fields=[
                FixedWidthField(name="id", start=0, width=4),
                FixedWidthField(name="name", start=4, width=10),
                FixedWidthField(name="score", start=14, width=4),
            ]
        )
    )
    decoder = DefaultDecoderFactory().create(cfg)
    assert list(decoder.decode(_chunked(raw))) == [
        {"id": "0001", "name": "Alice", "score": "0095"},
        {"id": "0002", "name": "Bob", "score": "0070"},
    ]


def test_file_normalizer_error_cases():
    bad_gzip = FileNormalizationConfig(compression="gzip")
    with pytest.raises(RuntimeFailure, match="invalid_source_data"):
        list(DefaultDecoderFactory().create(bad_gzip).decode(iter([b"not-gzip"])))

    bad_encoding = FileNormalizationConfig(encoding="no-such-codec-xyz")
    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        list(DefaultDecoderFactory().create(bad_encoding).decode(iter([b"{}"])))

    too_long = FileNormalizationConfig()
    with pytest.raises(RuntimeFailure, match="source_row_too_large"):
        list(
            DefaultDecoderFactory()
            .create(too_long, max_line_bytes=10)
            .decode(iter([b'{"name":"01234567890"}\n']))
        )


def test_data_normalization_pipeline_full_rules():
    rows = [
        {
            "Customer ID": " 101 ",
            "User": {"Email Address": " ALICE@EXAMPLE.COM "},
            "Amount": " $1,250.50 ",
            "IsActive": "YES",
            "SignupDate": "27/12/2026",
            "Notes": " N/A ",
        },
        {
            "Customer ID": " 102 ",
            "User": {"Email Address": " bob@example.com "},
            "Amount": " bad-num ",
            "IsActive": "no",
            "SignupDate": "01/01/2026",
            "Notes": "  ",
        },
    ]
    rules = [
        FlattenRule(kind="flatten", separator="_"),
        NormalizeColumnsRule(kind="normalize_columns", style="snake_case"),
        RenameRule(kind="rename", mapping={"user_email_address": "email"}),
        TrimRule(kind="trim"),
        EmptyToNullRule(kind="empty_to_null"),
        CaseRule(kind="case", columns=["email"], mode="lower"),
        RegexReplaceRule(kind="regex_replace", column="amount", pattern=r"[$,]", replacement=""),
        CastRule(kind="cast", column="customer_id", target="integer"),
        CastRule(kind="cast", column="amount", target="float", on_error="null"),
        CastRule(kind="cast", column="is_active", target="boolean"),
        CastRule(kind="cast", column="signup_date", target="date", formats=["%d/%m/%Y"]),
        FillNullRule(kind="fill_null", column="notes", value="none"),
    ]
    result = list(NormalizationPipeline().apply(rows, rules))
    assert result == [
        {
            "customer_id": 101,
            "email": "alice@example.com",
            "amount": 1250.5,
            "is_active": True,
            "signup_date": "2026-12-27",
            "notes": "none",
        },
        {
            "customer_id": 102,
            "email": "bob@example.com",
            "amount": None,
            "is_active": False,
            "signup_date": "2026-01-01",
            "notes": "none",
        },
    ]


def test_data_normalization_cast_fail_and_column_collision():
    pipeline = NormalizationPipeline()
    with pytest.raises(RuntimeFailure, match="normalization_failed"):
        list(
            pipeline.apply(
                [{"age": "abc"}],
                [CastRule(kind="cast", column="age", target="integer", on_error="fail")],
            )
        )
    with pytest.raises(RuntimeFailure, match="normalization_failed"):
        list(
            pipeline.apply(
                [{"First Name": "A", "first_name": "B"}],
                [NormalizeColumnsRule(kind="normalize_columns", style="snake_case")],
            )
        )


def test_end_to_end_extract_odd_file_then_normalize_then_validate(tmp_path, monkeypatch):
    ops = catalog()["operations"]
    assert isinstance(ops, dict) and "transform.normalize@1" in ops

    raw_csv = gzip.compress(
        b"\xef\xbb\xbf# preamble\r\n"
        b"Customer ID|Email|Amount\r\n"
        b" 1 | ALICE@EXAMPLE.COM | $10.50 \r\n"
        b" 2 | BOB@EXAMPLE.COM | $20.00 \r\n"
    )

    class SingleFileStore:
        @contextmanager
        def open(self, key: str, *, version_id=None, chunk_size: int = 65536):
            _ = (key, version_id, chunk_size)
            yield _chunked(raw_csv, 13)

        def get(self, key: str, *, version_id=None) -> bytes:
            _ = (key, version_id)
            return raw_csv

        def save(self, key: str, data: bytes, *, content_type="", overwrite=True) -> bool:
            _ = (key, data, content_type, overwrite)
            return True

    # Verify ObjectStorageExtractor uses file normalization directly
    direct = ObjectStorageExtractor(
        settings=S3Settings(
            bucket="b",
            key="odd.csv.gz",
            file=FileNormalizationConfig(
                compression="gzip",
                encoding="utf-8-sig",
                skip_rows=1,
                format=DelimitedFormat(delimiter="|"),
            ),
        ),
        arguments=Empty(),
        stores=type("F", (), {"create": lambda _self, _c, _s: SingleFileStore()})(),
    )
    assert len(list(direct.extract())) == 2

    # Full CLI pipeline: s3.extract@1 -> transform.normalize@1 -> quality.validate@1
    sources = tmp_path / "sources.json"
    sources.write_text(
        json.dumps(
            {
                "odd_s3": {
                    "operation": "s3.extract@1",
                    "bucket": "raw-bucket",
                    "key": "odd.csv.gz",
                    "file": {
                        "compression": "gzip",
                        "encoding": "utf-8-sig",
                        "skip_rows": 1,
                        "format": {"kind": "delimited", "delimiter": "|"},
                    },
                }
            }
        )
    )
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(sources))
    base_req = json.loads((EXAMPLES / "extract.json").read_text())

    extract_req = {
        **base_req,
        "operation": "s3.extract@1",
        "bindings": {"source": "odd_s3", "store": "staging"},
        "arguments": {},
    }
    with patch.object(DefaultObjectStoreFactory, "create", return_value=SingleFileStore()):
        extracted = json.loads(
            execute(json.dumps(extract_req), tmp_path).removeprefix("DF_RESULT ")
        )

    normalize_req = {
        **base_req,
        "operation": "transform.normalize@1",
        "context": base_req["context"] | {"task_id": "normalize"},
        "bindings": {"store": "staging"},
        "inputs": extracted["outputs"],
        "arguments": {
            "rules": [
                {"kind": "normalize_columns", "style": "snake_case"},
                {"kind": "trim"},
                {"kind": "case", "columns": ["email"], "mode": "lower"},
                {"kind": "regex_replace", "column": "amount", "pattern": r"[$]", "replacement": ""},
                {"kind": "cast", "column": "customer_id", "target": "integer"},
                {"kind": "cast", "column": "amount", "target": "float"},
            ]
        },
    }
    normalized = json.loads(execute(json.dumps(normalize_req), tmp_path).removeprefix("DF_RESULT "))

    validate_req = {
        **base_req,
        "operation": "quality.validate@1",
        "context": base_req["context"] | {"task_id": "validate"},
        "bindings": {"store": "staging"},
        "inputs": normalized["outputs"],
        "arguments": {
            "checks": [
                {"kind": "not_null", "column": "customer_id"},
                {"kind": "unique", "columns": ["customer_id"]},
                {"kind": "column_type", "column": "amount", "expected": "number"},
                {"kind": "range", "column": "amount", "min": 0},
                {"kind": "regex", "column": "email", "pattern": r"^[a-z]+@example\.com$"},
            ]
        },
    }
    validated = json.loads(execute(json.dumps(validate_req), tmp_path).removeprefix("DF_RESULT "))
    rows = list(LocalDatasetStore(tmp_path).read(validated["outputs"]["records"]["manifest"]))
    assert rows == [
        {"customer_id": 1, "email": "alice@example.com", "amount": 10.5},
        {"customer_id": 2, "email": "bob@example.com", "amount": 20.0},
    ]
