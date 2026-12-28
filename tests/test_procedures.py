"""Tests for stored procedures that return several results."""

import json
from datetime import date, datetime
from decimal import Decimal
from uuid import UUID

import pytest
from pydantic import ValidationError
from sqlalchemy.dialects.mssql.pymssql import MSDialect_pymssql

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.sql.engine import DefaultSqlEngineFactory
from dagfoundry_container.sql.procedures.contracts import (
    Procedure,
    ProcedureArgs,
    ProcedureSettings,
)
from dagfoundry_container.sql.procedures.sqlserver import ProcedureExtractor
from dagfoundry_container.storage import LocalDatasetStore

CALL = "EXEC dbo.usp_daily_risk @run_date = :run_date"
SUMMARY = (["desk", "pnl"], [("Rates", Decimal("10.50")), ("FX", Decimal(-3))])
DETAILS = (["id"], [(1,), (2,), (3,)])
MESSAGE = (None, [])


class DriverError(Exception):
    pass


class FakeServer:
    """The parts of an engine, a connection and a pymssql cursor that the extractor uses."""

    def __init__(self, *results):
        self.results = results
        self.calls = []
        self.commits = 0
        self.closed = 0
        self.fail_commit = False
        self.dialect = MSDialect_pymssql(paramstyle="pyformat")
        self.dialect.dbapi = type("Driver", (), {"Error": DriverError})

    def create(self, *_args, database=None):
        self.database = database
        return self

    def raw_connection(self):
        return self

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        if self.fail_commit:
            raise DriverError("secret")
        self.commits += 1

    def close(self):
        self.closed += 1

    def dispose(self):
        pass


class FakeCursor:
    def __init__(self, server):
        self.server = server

    def execute(self, *call):
        self.server.calls.append(call)
        self.pending = list(self.server.results)
        self.nextset()

    def nextset(self):
        self.description, self.rows, self.ended = None, [], False
        if not self.pending:
            return None
        current = self.pending.pop(0)
        if isinstance(current, Exception):
            raise current
        columns, rows = current
        self.description = columns and [(name, 1) for name in columns]
        self.rows = list(rows)
        return 1

    def fetchmany(self, size):
        if self.ended:
            # pymssql moves on to the next result, without a change to the description.
            description = self.description
            self.nextset()
            self.description = description
        batch, self.rows = self.rows[:size], self.rows[size:]
        self.ended = len(batch) < size
        return batch

    def close(self):
        pass


def settings(results=("summary", "details"), call=CALL, **extra):
    return ProcedureSettings.model_validate(
        {
            "url_env": "RISK_DB_URL",
            "procedures": {"daily_risk": {"call": call, "results": list(results)}},
            **extra,
        }
    )


def extract(server, config=None, params=None, **arguments):
    params = {"run_date": "2026-03-16"} if params is None else params
    args = ProcedureArgs(procedure=arguments.pop("procedure", "daily_risk"), params=params)
    args = args.model_copy(update=arguments)
    return list(ProcedureExtractor(config or settings(), args, engines=server).extract())


def values(rows, name):
    return [row["values"] for row in rows if row["result"] == name and row["values"] is not None]


def test_every_result_is_read_in_one_call_and_then_committed():
    server = FakeServer(MESSAGE, SUMMARY, MESSAGE, DETAILS, MESSAGE)
    rows = extract(server, settings(batch_size=2))
    assert values(rows, "summary") == [{"desk": "Rates", "pnl": 10.5}, {"desk": "FX", "pnl": -3}]
    assert values(rows, "details") == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert server.calls == [
        ("EXEC dbo.usp_daily_risk @run_date = %(run_date)s", {"run_date": "2026-03-16"})
    ]
    assert server.commits == 1


@pytest.mark.parametrize("batch_size", [1, 2, 3, 4, 1000])
def test_rows_of_two_results_are_never_mixed(batch_size):
    results = [(["n"], [(n,) for n in range(count)]) for count in (3, 0, 2, 4)]
    names = ["a", "b", "c", "d"]
    rows = extract(FakeServer(*results), settings(names, batch_size=batch_size))
    assert [len(values(rows, name)) for name in names] == [3, 0, 2, 4]
    with pytest.raises(RuntimeFailure, match="unexpected_result_count"):
        extract(FakeServer(*results), settings(["a"], batch_size=batch_size))


@pytest.mark.parametrize("results", [[SUMMARY], [SUMMARY, DETAILS, DETAILS], []])
def test_a_different_number_of_results_fails_without_a_commit(results):
    server = FakeServer(*results)
    with pytest.raises(RuntimeFailure, match="unexpected_result_count"):
        extract(server)
    assert server.commits == 0
    assert server.closed


def test_an_error_after_the_last_result_fails_without_a_commit():
    server = FakeServer(SUMMARY, DETAILS, DriverError("secret"))
    with pytest.raises(RuntimeFailure, match="^source_request_failed$"):
        extract(server)
    assert server.commits == 0


def test_params_must_match_the_call():
    for params in ({}, {"run_date": "x", "other": 1}, {"other": 1}):
        server = FakeServer(SUMMARY, DETAILS)
        with pytest.raises(RuntimeFailure, match="invalid_request"):
            extract(server, params=params)
        assert not server.calls
    server = FakeServer(SUMMARY, DETAILS)
    extract(server, settings(call="EXEC dbo.usp_all @like = '5%'"), params={})
    assert server.calls == [("EXEC dbo.usp_all @like = '5%'",)]


def test_only_allowed_procedures_and_databases():
    server = FakeServer(SUMMARY, DETAILS)
    with pytest.raises(RuntimeFailure, match="forbidden_procedure"):
        extract(server, procedure="other")
    with pytest.raises(RuntimeFailure, match="forbidden_database"):
        extract(server, database="other")
    extract(server, settings(databases=["risk"]), database="risk")
    assert server.database == "risk"


@pytest.mark.parametrize(
    "call",
    ["SELECT 1", "CALL p()", "EXEC", "EXEC ('SELECT 1')", "EXEC a; DROP TABLE b", "EXECp"],
)
def test_the_configured_call_must_be_one_exec(call):
    with pytest.raises(ValidationError):
        Procedure(call=call, results=["a"])


def test_the_configured_call_may_quote_a_semicolon():
    assert Procedure(call=" execute [my;proc] @a = 'x;y' ", results=["a"]).results == ["a"]
    with pytest.raises(ValidationError):
        Procedure(call="EXEC a", results=["a", "a"])


def test_values_become_json():
    names = ["", "day", "at", "key", "raw", "none", "flag"]
    key = UUID(int=1)
    row = (
        Decimal("7.0"),
        date(2026, 3, 16),
        datetime(2026, 3, 16, 9),
        key,
        b"\x01\xff",
        None,
        True,
    )
    rows = extract(FakeServer((names, [row])), settings(["only"]))
    assert values(rows, "only") == [
        {
            "column_1": 7,
            "day": "2026-03-16",
            "at": "2026-03-16T09:00:00",
            "key": str(key),
            "raw": "0x01ff",
            "none": None,
            "flag": True,
        }
    ]


def test_a_decimal_never_loses_digits():
    server = FakeServer((["n"], [(Decimal("12345678901234567.89"),)]))
    with pytest.raises(RuntimeFailure, match="inexact_decimal"):
        extract(server, settings(["only"]))
    rows = extract(server, settings(["only"], decimals="text"))
    assert values(rows, "only") == [{"n": "12345678901234567.89"}]


def test_columns_and_values_that_cannot_be_stored():
    with pytest.raises(RuntimeFailure, match="duplicate_columns"):
        extract(FakeServer((["id", "id"], [])), settings(["only"]))
    with pytest.raises(RuntimeFailure, match="unsupported_value"):
        extract(FakeServer((["id"], [(object(),)])), settings(["only"]))


def test_another_database_is_refused(monkeypatch):
    monkeypatch.setenv("RISK_DB_URL", "sqlite://")
    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        extract(DefaultSqlEngineFactory())


@pytest.fixture
def run(tmp_path, monkeypatch):
    """Run operations against `run.server` and return their outputs."""
    config = {"operation": "procedure.extract@1", **settings().model_dump(exclude_none=True)}
    (tmp_path / "sources.json").write_text(json.dumps({"risk_db": config}), encoding="utf-8")
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(tmp_path / "sources.json"))

    def run_operation(operation, task_id, arguments, inputs=None, **bindings):
        request = {
            "protocol": 1,
            "operation": operation,
            "context": {
                "environment": "test",
                "release": "r1",
                "dag_id": "d",
                "run_id": "run1",
                "task_id": task_id,
                "map_index": -1,
                "try_number": 1,
                "attempt_id": "a1",
            },
            "bindings": {"store": "staging", **bindings},
            "inputs": inputs or {},
            "arguments": arguments,
        }
        return json.loads(execute(json.dumps(request), tmp_path).removeprefix("DF_RESULT "))

    def procedure():
        arguments = {"procedure": "daily_risk", "params": {"run_date": "2026-03-16"}}
        return run_operation("procedure.extract@1", "proc", arguments, source="risk_db")

    run_operation.server = FakeServer(SUMMARY, (["id"], []))
    run_operation.procedure = procedure
    run_operation.store = LocalDatasetStore(tmp_path)
    run_operation.root = tmp_path
    monkeypatch.setattr(
        DefaultSqlEngineFactory,
        "create",
        lambda _self, *a, **k: run_operation.server.create(*a, **k),
    )
    return run_operation


def test_a_report_for_each_result_and_a_retry_that_reuses_them(run):
    first = run.procedure()
    assert first["metrics"] == {"results": 2, "dataset_rows": 2, "rows_written": 2}
    assert run.procedure()["metrics"]["rows_written"] == 0
    assert len(run.server.calls) == 1

    reports = {}
    for name, column in (("summary", "pnl"), ("details", "id")):
        rows = run("procedure.result@1", name, {"result": name}, first["outputs"])["outputs"]
        spec = {
            "filename": f"{name}.csv",
            "columns": [{"source": column, "header": column.upper(), "format": {"decimals": 2}}],
        }
        report = run("report.generate@1", f"{name}_report", spec, rows)["outputs"]["report"]
        folder = (run.root / report["manifest"]).parent
        reports[name] = next(folder.glob("*.csv")).read_text(encoding="utf-8")
    assert reports == {"summary": "PNL\n10.50\n-3.00\n", "details": "ID\n"}


def test_an_unknown_result_fails_but_an_empty_one_does_not(run):
    results = run.procedure()["outputs"]
    empty = run("procedure.result@1", "a", {"result": "details"}, results)
    assert empty["metrics"]["dataset_rows"] == 0
    with pytest.raises(RuntimeFailure, match="unknown_result"):
        run("procedure.result@1", "b", {"result": "detail"}, results)


def test_a_failed_commit_publishes_nothing(run):
    run.server.fail_commit = True
    with pytest.raises(RuntimeFailure, match="source_request_failed"):
        run.procedure()
    assert not list((run.root / "datasets").glob("*/manifest.json"))
    run.server.fail_commit = False
    run.procedure()
    assert len(run.server.calls) == 2


def test_the_catalog_keeps_results_apart_from_records():
    operations = catalog()["operations"]
    results = {"$ref": "#/$defs/ResultSets"}
    assert operations["procedure.extract@1"]["outputs"]["properties"]["records"] == results
    selector = operations["procedure.result@1"]
    assert selector["request"]["$defs"]["ResultSetsPort"]["properties"]["records"] == results
    assert selector["outputs"]["properties"]["records"] == {"$ref": "#/$defs/Records"}
