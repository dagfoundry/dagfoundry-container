"""Tests for declarative client report mapping, pluggable renderers, and report.generate@1 CLI."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Commit
from dagfoundry_container.reporting.contracts import (
    ColumnFormat,
    DelimitedReportFormat,
    ExcelReportFormat,
    FixedWidthReportFormat,
    HtmlReportFormat,
    JsonlReportFormat,
    JsonReportFormat,
    PdfReportFormat,
    ReportColumn,
    ReportSpec,
    SortKey,
    SummaryAggregate,
    SummarySpec,
)
from dagfoundry_container.reporting.generator import ReportGenerator
from dagfoundry_container.reporting.mapper import map_report
from dagfoundry_container.reporting.renderers.excel import ExcelReportRenderer
from dagfoundry_container.reporting.renderers.pdf import PdfReportRenderer
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"

SAMPLE_DATA = [
    {
        "customer_id": 2,
        "name": "Bob <Ops>",
        "amount": 1250.5,
        "signup_date": "2026-01-05",
        "active": False,
    },
    {
        "customer_id": 1,
        "name": "Alice",
        "amount": 500.0,
        "signup_date": "2026-12-27",
        "active": True,
    },
    {
        "customer_id": 3,
        "name": None,
        "amount": None,
        "signup_date": None,
        "active": True,
    },
]


def test_delimited_report_with_mapping_sorting_formatting_and_summary():
    spec = ReportSpec(
        filename="client_a_sales.csv",
        columns=[
            ReportColumn(source="customer_id", header="Account #"),
            ReportColumn(source="name", header="Client Name", default="Unknown"),
            ReportColumn(
                source="amount",
                header="Total Due",
                format=ColumnFormat(
                    decimals=2,
                    thousands_sep=True,
                    prefix="$",
                    null_label="N/A",
                ),
            ),
            ReportColumn(
                source="signup_date",
                header="Joined",
                format=ColumnFormat(date_format="%d/%m/%Y", null_label="-"),
            ),
            ReportColumn(
                source="active",
                header="Active",
                format=ColumnFormat(true_label="Yes", false_label="No"),
            ),
            ReportColumn(header="Region", constant="EMEA"),
        ],
        sort_by=[SortKey(column="customer_id")],
        summary=SummarySpec(
            label_column="Client Name",
            label="Grand Total",
            aggregates=[SummaryAggregate(column="Total Due", op="sum")],
        ),
        format=DelimitedReportFormat(bom=True, line_ending="\r\n"),
    )
    artifact = ReportGenerator().generate(SAMPLE_DATA, spec)
    assert artifact.mime_type == "text/csv"
    assert artifact.rows == 3
    assert artifact.content.startswith(b"\xef\xbb\xbf")
    lines = artifact.content.decode("utf-8-sig").splitlines()
    assert lines == [
        "Account #,Client Name,Total Due,Joined,Active,Region",
        "1,Alice,$500.00,27/12/2026,Yes,EMEA",
        '2,Bob <Ops>,"$1,250.50",05/01/2026,No,EMEA',
        "3,Unknown,N/A,-,Yes,EMEA",
        ',Grand Total,"$1,750.50",,,',
    ]


def test_json_jsonl_fixed_width_and_html_renderers():
    gen = ReportGenerator()
    rows = [{"id": 1, "name": "Alice", "amt": 42.5}, {"id": 2, "name": "Bob & Co", "amt": 7.5}]

    json_art = gen.generate(
        rows,
        ReportSpec(
            filename="out.json",
            columns=[
                ReportColumn(source="id", header="id"),
                ReportColumn(source="amt", header="amount"),
            ],
            format=JsonReportFormat(root_key="records", indent=2),
        ),
    )
    assert json.loads(json_art.content) == {
        "records": [{"id": 1, "amount": 42.5}, {"id": 2, "amount": 7.5}]
    }

    jsonl_art = gen.generate(
        rows,
        ReportSpec(
            filename="out.jsonl",
            columns=[ReportColumn(source="id", header="id")],
            format=JsonlReportFormat(),
        ),
    )
    assert jsonl_art.content == b'{"id":1}\n{"id":2}\n'

    fw_art = gen.generate(
        rows,
        ReportSpec(
            filename="bank.txt",
            columns=[
                ReportColumn(
                    source="id",
                    header="ID",
                    format=ColumnFormat(width=4, align="right", pad_char="0"),
                ),
                ReportColumn(
                    source="name",
                    header="NAME",
                    format=ColumnFormat(width=8, align="left"),
                ),
            ],
            format=FixedWidthReportFormat(include_header=True),
        ),
    )
    assert fw_art.content.decode("utf-8").splitlines() == [
        "  IDNAME    ",
        "0001Alice   ",
        "0002Bob & Co",
    ]

    html_art = gen.generate(
        rows,
        ReportSpec(
            filename="report.html",
            columns=[
                ReportColumn(source="name", header="Customer"),
                ReportColumn(
                    source="amt",
                    header="Total",
                    format=ColumnFormat(decimals=2, prefix="$"),
                ),
            ],
            summary=SummarySpec(aggregates=[SummaryAggregate(column="Total", op="sum")]),
            format=HtmlReportFormat(title="Sales <Q4>", subtitle="Client Copy"),
        ),
    )
    doc = html_art.content.decode("utf-8")
    assert "Sales &lt;Q4&gt;" in doc
    assert "Bob &amp; Co" in doc
    assert "<tfoot><tr><td>Total</td><td>$50.00</td></tr></tfoot>" in doc


def test_excel_and_pdf_renderers_fake_and_missing_sdk():
    spec = ReportSpec(
        filename="r.xlsx",
        columns=[ReportColumn(source="id", header="ID")],
        format=ExcelReportFormat(sheet_name="Sales"),
    )
    mapped = map_report([{"id": 1}, {"id": 2}], spec)

    written_rows: list[list[str]] = []

    class FakeSheet:
        title = ""
        freeze_panes = None

        def append(self, row: list[str]) -> None:
            written_rows.append(row)

    class FakeWorkbook:
        def __init__(self) -> None:
            self.active = FakeSheet()

        def save(self, buf) -> None:
            buf.write(b"FAKE-XLSX")

    fake_openpyxl = type("FakeOpenpyxl", (), {"Workbook": FakeWorkbook})
    xlsx = ExcelReportRenderer(loader=lambda: fake_openpyxl).render(mapped, "r.xlsx", spec.format)
    assert xlsx.content == b"FAKE-XLSX"
    assert written_rows == [["ID"], ["1"], ["2"]]

    with (
        patch(
            "dagfoundry_container.reporting.renderers.excel.importlib.import_module",
            side_effect=ImportError("no openpyxl"),
        ),
        pytest.raises(RuntimeFailure, match="component_unavailable"),
    ):
        ExcelReportRenderer().render(mapped, "r.xlsx", spec.format)

    pdf_spec = ReportSpec(
        filename="r.pdf",
        columns=[ReportColumn(source="id", header="ID")],
        format=PdfReportFormat(title="Executive Summary"),
    )
    fake_weasy = type(
        "FakeWeasy",
        (),
        {"HTML": lambda *, string: type("Doc", (), {"write_pdf": lambda _self: b"%PDF-1.7"})()},
    )
    pdf = PdfReportRenderer(loader=lambda: fake_weasy).render(mapped, "r.pdf", pdf_spec.format)
    assert pdf.content == b"%PDF-1.7" and pdf.mime_type == "application/pdf"

    for error in (ImportError("no weasyprint"), OSError("cannot load library")):
        with (
            patch(
                "dagfoundry_container.reporting.renderers.pdf.importlib.import_module",
                side_effect=error,
            ),
            pytest.raises(RuntimeFailure, match="component_unavailable"),
        ):
            PdfReportRenderer().render(mapped, "r.pdf", pdf_spec.format)


def test_cli_report_generate_publish_replay_and_conflict(tmp_path):
    assert "openpyxl" not in sys.modules and "weasyprint" not in sys.modules
    ops = catalog()["operations"]
    assert isinstance(ops, dict) and "report.generate@1" in ops

    store = LocalDatasetStore(tmp_path)
    ds = store.publish(
        Commit(key="e" * 64, fingerprint="f" * 64),
        [{"id": 1, "name": "Alice", "revenue": 100.5}, {"id": 2, "name": "Bob", "revenue": 49.5}],
    )
    base_req = json.loads((EXAMPLES / "extract.json").read_text())
    report_req = {
        **base_req,
        "operation": "report.generate@1",
        "context": base_req["context"] | {"task_id": "build_report"},
        "bindings": {"store": "staging"},
        "inputs": {"records": {"store": "staging", "manifest": ds.manifest}},
        "arguments": {
            "filename": "revenue_report.csv",
            "columns": [
                {"source": "name", "header": "Customer"},
                {
                    "source": "revenue",
                    "header": "Revenue",
                    "format": {"decimals": 2, "prefix": "$"},
                },
            ],
            "summary": {"aggregates": [{"column": "Revenue", "op": "sum"}]},
            "format": {"kind": "delimited"},
        },
    }
    first = json.loads(execute(json.dumps(report_req), tmp_path).removeprefix("DF_RESULT "))
    manifest = first["outputs"]["report"]["manifest"]
    key = manifest.split("/")[1]
    assert first["metrics"]["report_rows"] == 2
    assert first["metrics"]["rows_written"] == 2

    out_file = tmp_path / "reports" / key / "revenue_report.csv"
    assert out_file.read_text(encoding="utf-8").splitlines() == [
        "Customer,Revenue",
        "Alice,$100.50",
        "Bob,$49.50",
        "Total,$150.00",
    ]

    # Replay reuses existing report artifact
    replay_req = {
        **report_req,
        "context": report_req["context"] | {"try_number": 2, "attempt_id": "attempt-b"},
    }
    replay = json.loads(execute(json.dumps(replay_req), tmp_path).removeprefix("DF_RESULT "))
    assert replay["outputs"] == first["outputs"]
    assert replay["metrics"]["rows_written"] == 0

    # Changing spec on same commit key raises commit_conflict
    changed_req = {
        **report_req,
        "arguments": report_req["arguments"] | {"filename": "different.csv"},
    }
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        execute(json.dumps(changed_req), tmp_path)
