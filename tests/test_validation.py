"""Tests for declarative validation checks and switchable Python, DuckDB, and Polars engines."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.validation.contracts import (
    AcceptedValues,
    ColumnTypeCheck,
    LengthCheck,
    NotNull,
    RangeCheck,
    RegexCheck,
    RowCountCheck,
    Unique,
    Validation,
)
from dagfoundry_container.validation.engines.duckdb import DuckDBValidationEngine
from dagfoundry_container.validation.engines.polars import PolarsValidationEngine
from dagfoundry_container.validation.engines.python import PythonValidationEngine
from dagfoundry_container.validation.registry import DefaultValidationEngineFactory

EXAMPLES = Path(__file__).parents[1] / "examples"


SAMPLE_ROWS = [
    {"id": 1, "email": "alice@example.com", "status": "active", "score": 95.5, "vip": True},
    {"id": 2, "email": "bob@example.com", "status": "pending", "score": 70, "vip": False},
    {"id": 3, "email": None, "status": None, "score": None, "vip": None},
]


def test_python_engine_all_checks_pass():
    engine = PythonValidationEngine()
    checks = [
        NotNull(kind="not_null", column="id"),
        Unique(kind="unique", columns=["id"]),
        AcceptedValues(kind="accepted_values", column="status", values=["active", "pending"]),
        RangeCheck(kind="range", column="score", min=0, max=100),
        RegexCheck(kind="regex", column="email", pattern=r"^[^@]+@example\.com$"),
        LengthCheck(kind="length", column="email", min=5, max=30),
        ColumnTypeCheck(kind="column_type", column="id", expected="integer"),
        ColumnTypeCheck(kind="column_type", column="score", expected="number"),
        ColumnTypeCheck(kind="column_type", column="vip", expected="boolean"),
        ColumnTypeCheck(kind="column_type", column="email", expected="string"),
        RowCountCheck(kind="row_count", min=1, max=10),
    ]
    summary = engine.validate(SAMPLE_ROWS, checks)
    assert summary.rows_checked == 3
    assert summary.checks_run == len(checks)


@pytest.mark.parametrize(
    "rows, check",
    [
        ([{"id": None}], NotNull(kind="not_null", column="id")),
        ([{"id": 1}, {"id": 1}], Unique(kind="unique", columns=["id"])),
        (
            [{"a": 1, "b": "x"}, {"a": 1, "b": "x"}],
            Unique(kind="unique", columns=["a", "b"]),
        ),
        (
            [{"status": "deleted"}],
            AcceptedValues(kind="accepted_values", column="status", values=["active"]),
        ),
        (
            [{"flag": True}],
            AcceptedValues(kind="accepted_values", column="flag", values=[1]),
        ),
        (
            [{"status": None}],
            AcceptedValues(
                kind="accepted_values", column="status", values=["active"], allow_null=False
            ),
        ),
        ([{"score": 101}], RangeCheck(kind="range", column="score", min=0, max=100)),
        ([{"score": True}], RangeCheck(kind="range", column="score", min=0, max=10)),
        ([{"email": "bad"}], RegexCheck(kind="regex", column="email", pattern=r"@")),
        ([{"code": "a"}], LengthCheck(kind="length", column="code", min=3)),
        ([{"id": True}], ColumnTypeCheck(kind="column_type", column="id", expected="integer")),
        ([{"id": 1.5}], ColumnTypeCheck(kind="column_type", column="id", expected="integer")),
        ([], RowCountCheck(kind="row_count", min=1)),
        ([{"id": 1}, {"id": 2}], RowCountCheck(kind="row_count", max=1)),
    ],
)
def test_python_engine_failures(rows, check):
    engine = PythonValidationEngine()
    with pytest.raises(RuntimeFailure, match="quality_check_failed"):
        engine.validate(rows, [check])


@pytest.mark.parametrize(
    "payload",
    [
        {"checks": [{"kind": "range", "column": "x"}]},
        {"checks": [{"kind": "range", "column": "x", "min": 10, "max": 5}]},
        {"checks": [{"kind": "length", "column": "x"}]},
        {"checks": [{"kind": "length", "column": "x", "min": 5, "max": 2}]},
        {"checks": [{"kind": "row_count"}]},
        {"checks": [{"kind": "row_count", "min": 5, "max": 2}]},
        {"checks": [{"kind": "regex", "column": "x", "pattern": "[unclosed"}]},
        {"engine": "unknown_engine", "checks": []},
    ],
)
def test_validation_contract_rejects_invalid_definitions(payload):
    with pytest.raises(ValidationError):
        Validation.model_validate(payload)


def test_optional_engines_report_component_unavailable_when_missing():
    factory = DefaultValidationEngineFactory()

    duckdb_engine = factory.create("duckdb")
    with (
        patch(
            "dagfoundry_container.validation.engines.duckdb.importlib.import_module",
            side_effect=ImportError("no duckdb"),
        ),
        pytest.raises(RuntimeFailure, match="component_unavailable"),
    ):
        duckdb_engine.validate(SAMPLE_ROWS, [NotNull(kind="not_null", column="id")])

    polars_engine = factory.create("polars")
    with (
        patch(
            "dagfoundry_container.validation.engines.polars.importlib.import_module",
            side_effect=ImportError("no polars"),
        ),
        pytest.raises(RuntimeFailure, match="component_unavailable"),
    ):
        polars_engine.validate(SAMPLE_ROWS, [NotNull(kind="not_null", column="id")])


def test_duckdb_engine_executes_checks_with_fake_driver():
    executed_sql: list[tuple[str, list[object]]] = []

    class FakeResult:
        def __init__(self, rows):
            self._rows = rows

        def fetchone(self):
            return self._rows[0] if self._rows else None

        def fetchall(self):
            return self._rows

    class FakeConnection:
        def __init__(self, fail_next: bool = False) -> None:
            self.fail_next = fail_next
            self.closed = False

        def execute(self, sql: str, params=None):
            executed_sql.append((sql, list(params or [])))
            if sql == "DESCRIBE _dataset":
                return FakeResult(
                    [
                        ("id", "BIGINT"),
                        ("email", "VARCHAR"),
                        ("status", "VARCHAR"),
                        ("score", "DOUBLE"),
                        ("vip", "BOOLEAN"),
                    ]
                )
            if sql.startswith("SELECT COUNT(*)"):
                return FakeResult([(1 if self.fail_next else 0,)])
            return FakeResult([])

        def close(self) -> None:
            self.closed = True

    class FakeDuckDB:
        def __init__(self, fail_next: bool = False) -> None:
            self.fail_next = fail_next

        def connect(self, target: str) -> FakeConnection:
            assert target == ":memory:"
            return FakeConnection(self.fail_next)

    checks = [
        NotNull(kind="not_null", column="id"),
        Unique(kind="unique", columns=["id"]),
        AcceptedValues(kind="accepted_values", column="status", values=["active", "pending"]),
        RangeCheck(kind="range", column="score", min=0, max=100),
        RegexCheck(kind="regex", column="email", pattern=r"@example\.com$"),
        LengthCheck(kind="length", column="email", min=3, max=40),
        ColumnTypeCheck(kind="column_type", column="vip", expected="boolean"),
        RowCountCheck(kind="row_count", min=1, max=5),
    ]
    engine = DuckDBValidationEngine(loader=lambda: FakeDuckDB(fail_next=False))
    summary = engine.validate(SAMPLE_ROWS, checks)
    assert summary.rows_checked == 3
    assert summary.checks_run == len(checks)
    assert any("read_json_auto(?)" in sql for sql, _ in executed_sql)

    failing = DuckDBValidationEngine(loader=lambda: FakeDuckDB(fail_next=True))
    with pytest.raises(RuntimeFailure, match="quality_check_failed"):
        failing.validate(SAMPLE_ROWS, [NotNull(kind="not_null", column="id")])


def test_polars_engine_executes_checks_with_fake_driver():
    class FakeDtype:
        def __init__(self, kind: str) -> None:
            self.kind = kind

        def is_integer(self) -> bool:
            return self.kind == "integer"

        def is_numeric(self) -> bool:
            return self.kind in ("integer", "number")

        def __eq__(self, other: object) -> bool:
            return isinstance(other, FakeDtype) and self.kind == other.kind

    class FakeBoolSeries:
        def __init__(self, values: list[bool]) -> None:
            self._values = values

        def all(self) -> bool:
            return all(self._values)

        def any(self) -> bool:
            return any(self._values)

    class FakeStrNamespace:
        def __init__(self, values: list[str]) -> None:
            self._values = values

        def contains(self, pattern: str) -> FakeBoolSeries:
            import re

            compiled = re.compile(pattern)
            return FakeBoolSeries([compiled.search(v) is not None for v in self._values])

        def len_chars(self) -> "FakeSeries":
            return FakeSeries([len(v) for v in self._values], FakeDtype("integer"))

    class FakeSeries:
        def __init__(self, values: list[object], dtype: FakeDtype) -> None:
            self._values = values
            self.dtype = dtype

        def null_count(self) -> int:
            return sum(1 for v in self._values if v is None)

        def drop_nulls(self) -> "FakeSeries":
            return FakeSeries([v for v in self._values if v is not None], self.dtype)

        def len(self) -> int:
            return len(self._values)

        def is_in(self, allowed: list[object]) -> FakeBoolSeries:
            return FakeBoolSeries([v in allowed for v in self._values])

        def __lt__(self, other: float) -> FakeBoolSeries:
            return FakeBoolSeries([v < other for v in self._values])  # type: ignore[operator]

        def __gt__(self, other: float) -> FakeBoolSeries:
            return FakeBoolSeries([v > other for v in self._values])  # type: ignore[operator]

        @property
        def str(self) -> FakeStrNamespace:
            return FakeStrNamespace([str(v) for v in self._values])

    class FakeDataFrame:
        def __init__(self, rows: list[dict[str, object]]) -> None:
            self._rows = rows
            self.columns = list(rows[0].keys()) if rows else []
            self.height = len(rows)

        def get_column(self, name: str) -> FakeSeries:
            values = [r.get(name) for r in self._rows]
            non_null = [v for v in values if v is not None]
            if not non_null:
                dtype = FakeDtype("null")
            elif all(isinstance(v, bool) for v in non_null):
                dtype = FakeDtype("boolean")
            elif all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
                dtype = FakeDtype("integer")
            elif all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
                dtype = FakeDtype("number")
            else:
                dtype = FakeDtype("string")
            return FakeSeries(values, dtype)

        def select(self, cols: list[str]) -> "FakeDataFrame":
            return FakeDataFrame([{c: r.get(c) for c in cols} for r in self._rows])

        def drop_nulls(self) -> "FakeDataFrame":
            return FakeDataFrame([r for r in self._rows if all(v is not None for v in r.values())])

        def is_duplicated(self) -> FakeBoolSeries:
            seen: set[tuple[object, ...]] = set()
            flags: list[bool] = []
            for r in self._rows:
                key = tuple(r.values())
                flags.append(key in seen)
                seen.add(key)
            return FakeBoolSeries(flags)

    class FakePolars:
        String = FakeDtype("string")
        Boolean = FakeDtype("boolean")

        @staticmethod
        def DataFrame(rows: list[dict[str, object]]) -> FakeDataFrame:
            return FakeDataFrame(rows)

    engine = PolarsValidationEngine(loader=lambda: FakePolars)
    checks = [
        NotNull(kind="not_null", column="id"),
        Unique(kind="unique", columns=["id"]),
        AcceptedValues(kind="accepted_values", column="status", values=["active", "pending"]),
        RangeCheck(kind="range", column="score", min=0, max=100),
        RegexCheck(kind="regex", column="email", pattern=r"@example\.com$"),
        LengthCheck(kind="length", column="email", min=5, max=30),
        ColumnTypeCheck(kind="column_type", column="vip", expected="boolean"),
        RowCountCheck(kind="row_count", min=1, max=5),
    ]
    summary = engine.validate(SAMPLE_ROWS, checks)
    assert summary.rows_checked == 3
    assert summary.checks_run == len(checks)

    with pytest.raises(RuntimeFailure, match="quality_check_failed"):
        engine.validate([{"id": 1}, {"id": 1}], [Unique(kind="unique", columns=["id"])])


def test_cli_validate_with_extended_checks_and_lazy_imports(tmp_path):
    assert "duckdb" not in sys.modules and "polars" not in sys.modules
    cat = catalog()
    validate_schema = json.dumps(cat["operations"]["quality.validate@1"]["request"])  # type: ignore[index]
    assert (
        "duckdb" in validate_schema and "polars" in validate_schema and "unique" in validate_schema
    )

    extract_req = json.loads((EXAMPLES / "extract.json").read_text())
    extracted = json.loads(execute(json.dumps(extract_req), tmp_path).removeprefix("DF_RESULT "))

    validate_req = {
        **extract_req,
        "operation": "quality.validate@1",
        "context": extract_req["context"] | {"task_id": "validate"},
        "bindings": {"store": "staging"},
        "inputs": extracted["outputs"],
        "arguments": {
            "engine": "python",
            "checks": [
                {"kind": "not_null", "column": "customer_id"},
                {"kind": "unique", "columns": ["customer_id"]},
                {"kind": "regex", "column": "email", "pattern": r"@example\.invalid$"},
                {"kind": "row_count", "min": 100, "max": 100},
            ],
        },
    }
    validated = json.loads(execute(json.dumps(validate_req), tmp_path).removeprefix("DF_RESULT "))
    assert validated["outputs"] == extracted["outputs"]
    assert validated["metrics"] == {"rows_checked": 100, "checks_run": 4}
    assert "duckdb" not in sys.modules and "polars" not in sys.modules
