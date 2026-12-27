import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

from dagfoundry_container.catalog import OPERATIONS, catalog
from dagfoundry_container.cli import REQUEST_LIMIT, execute, main
from dagfoundry_container.dispatch import resolve
from dagfoundry_container.errors import RuntimeFailure

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def extract():
    return {
        "protocol": 1,
        "operation": "database.extract@1",
        "context": {
            "environment": "pilot",
            "release": "r1",
            "dag_id": "customer_ingestion",
            "run_id": "demo",
            "task_id": "extract",
            "map_index": -1,
            "try_number": 1,
            "attempt_id": "first",
        },
        "bindings": {"source": "customers_read", "store": "staging"},
        "arguments": {"table": "customers"},
        "inputs": {},
    }


def run(request, root):
    line = execute(json.dumps(request), root)
    assert line.startswith("DF_RESULT ") and len(line.encode()) <= 4096
    result = json.loads(line.removeprefix("DF_RESULT "))
    assert result["attempt_id"] == request["context"]["attempt_id"]
    assert result["operation"] == request["operation"]
    assert result["protocol"] == 1
    return result["outputs"]


@pytest.mark.parametrize(
    "changes, code",
    [
        ({"protocol": True}, "unsupported_protocol"),
        ({"operation": "database.extract@9"}, "unknown_operation"),
        ({"operation": "os:system"}, "unknown_operation"),
        ({"module": "os"}, "invalid_request"),
        ({"arguments": {"table": 1}}, "invalid_request"),
        ({"bindings": {"store": "staging", "source": "os"}}, "unknown_binding"),
        ({"bindings": {"store": "..", "source": "customers_read"}}, "invalid_request"),
        ({"context": {}}, "invalid_request"),
    ],
)
def test_rejected_before_dispatch(extract, changes, code, tmp_path):
    with patch("dagfoundry_container.dispatch.resolve") as loader:
        with pytest.raises(RuntimeFailure, match=code):
            run(extract | changes, tmp_path)
        loader.assert_not_called()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("raw", ["", "[]", "{", '{"a":1,"a":2}', " " * (REQUEST_LIMIT + 1)])
def test_invalid_wire_format(raw, tmp_path):
    with pytest.raises(RuntimeFailure):
        execute(raw, tmp_path)


def test_invalid_requests_never_reach_logs(monkeypatch, capsys, extract):
    secret = "customer-sensitive-value"
    monkeypatch.setattr(sys, "argv", ["dagfoundry-container", "run"])
    monkeypatch.setenv("DAGFOUNDRY_REQUEST", json.dumps(extract | {"password": secret}))
    assert main() != 0
    captured = capsys.readouterr()
    assert captured.out == ""
    assert secret not in captured.err
    assert "invalid_request" in captured.err


def test_image_catalog_matches_handlers():
    import inspect

    for operation, spec in OPERATIONS.items():
        assert spec.request.model_json_schema()["properties"]["operation"]["const"] == operation
        inspect.signature(resolve(spec.handler)).bind(object(), object())
    assert catalog()["protocol"] == 1
    assert "dagfoundry_container.operations" not in json.dumps(catalog())


def test_dynamic_loading_in_a_clean_process(tmp_path, extract):
    probe = """
import os, sys
from pathlib import Path
from dagfoundry_container.cli import execute
assert not any(name.startswith("dagfoundry_container.operations.") for name in sys.modules)
execute(os.environ["DAGFOUNDRY_REQUEST"], Path(sys.argv[1]))
assert "dagfoundry_container.operations.extract" in sys.modules
assert "dagfoundry_container.connectors.fixture_source_v1" in sys.modules
assert "dagfoundry_container.operations.load" not in sys.modules
assert not {"sqlalchemy", "boto3", "httpx", "graphql"}.intersection(sys.modules)
assert "dagfoundry_container.connectors.fixture_target_v1" not in sys.modules
"""
    subprocess.run(
        [sys.executable, "-c", probe, str(tmp_path)],
        check=True,
        env={
            **os.environ,
            "PYTHONPATH": str(ROOT / "src"),
            "DAGFOUNDRY_REQUEST": json.dumps(extract),
        },
    )


def test_bad_registration():
    with pytest.raises(RuntimeFailure, match="component_unavailable"):
        resolve("dagfoundry_container.nonexistent:run")
    with pytest.raises(RuntimeFailure, match="invalid_component"):
        resolve("dagfoundry_container:__name__")


def test_retry_reuses_dataset_and_detects_changed_input(extract, tmp_path):
    ref = run(extract, tmp_path)
    extract["context"].update(try_number=2, attempt_id="second")
    assert run(extract, tmp_path) == ref
    extract["arguments"]["table"] = "customers_invalid"
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        run(extract, tmp_path)


def test_bad_projection(extract, tmp_path):
    records = run(extract, tmp_path)
    project = dict(
        extract,
        context=extract["context"] | {"task_id": "project"},
        operation="transform.project@1",
        bindings={"store": "staging"},
        inputs=records,
    )
    for columns, code in [(["absent"], "missing_column"), (["name", "name"], "duplicate_column")]:
        with pytest.raises(RuntimeFailure, match=code):
            run(project | {"arguments": {"columns": columns}}, tmp_path)
    assert len(list(tmp_path.rglob("manifest.json"))) == 1


def test_corrupt_input_rolls_back_load(extract, tmp_path):
    records = run(extract, tmp_path)
    part = (tmp_path / records["records"]["manifest"]).with_name("records.jsonl")
    part.write_bytes(part.read_bytes().replace(b"Customer 100", b"Customer 101", 1))
    load = dict(
        extract,
        context=extract["context"] | {"task_id": "load"},
        operation="warehouse.load@1",
        bindings={"store": "staging", "target": "warehouse_write"},
        inputs=records,
        arguments={"table": "dim_customers"},
    )
    with pytest.raises(RuntimeFailure, match="invalid_dataset"):
        run(load, tmp_path)
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()


def pipeline(root, *args):
    return subprocess.run(
        [sys.executable, str(ROOT / "examples/pipeline.py"), "--data-dir", str(root), *args],
        env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_process_pipeline_and_replay(tmp_path):
    result = pipeline(tmp_path, "--project")
    assert result.returncode == 0, result.stderr
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (100,)
        assert db.execute("SELECT COUNT(*) FROM receipts").fetchone() == (1,)
        row = json.loads(db.execute("SELECT payload FROM dim_customers LIMIT 1").fetchone()[0])
        assert set(row) == {"customer_id", "name"}


def test_quality_gate_stops_load(tmp_path):
    result = pipeline(tmp_path, "--invalid")
    assert result.returncode != 0
    assert "quality_check_failed" in result.stderr
    assert not (tmp_path / "warehouse.sqlite3").exists()


def test_acknowledgement_loss_does_not_require_source_on_retry(tmp_path, extract):
    records = run(extract, tmp_path)
    load = dict(
        extract,
        context=extract["context"] | {"task_id": "load"},
        operation="warehouse.load@1",
        bindings={"store": "staging", "target": "warehouse_write"},
        inputs=records,
        arguments={"table": "dim_customers"},
    )
    receipt = run(load, tmp_path)
    # Simulate a worker retrying after shared staging has been taken offline.
    (tmp_path / "datasets").rename(tmp_path / "offline")
    load["context"].update(try_number=2, attempt_id="retry")
    replay = json.loads(execute(json.dumps(load), tmp_path).removeprefix("DF_RESULT "))
    assert replay["outputs"] == receipt
    assert replay["metrics"] == {"batch_rows": 100, "rows_written": 0}
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (100,)


def test_validate_keeps_the_same_reference_and_checks_the_store(tmp_path, extract):
    records = run(extract, tmp_path)
    validate = dict(
        extract,
        operation="quality.validate@1",
        context=extract["context"] | {"task_id": "validate"},
        bindings={"store": "staging"},
        inputs=records,
        arguments={},
    )
    assert run(validate, tmp_path) == records
    records["records"]["store"] = "another_team"
    with pytest.raises(RuntimeFailure, match="unknown_binding"):
        run(validate, tmp_path)


def test_bad_handler_output_is_never_reported_as_success(tmp_path, extract):
    with (
        patch("dagfoundry_container.dispatch.resolve", return_value=lambda *_: {}),
        pytest.raises(RuntimeFailure, match="invalid_result"),
    ):
        run(extract, tmp_path)


def test_sigterm_exits_cleanly_with_sanitized_error(monkeypatch, capsys, extract):
    import signal

    monkeypatch.setattr(sys, "argv", ["dagfoundry-container", "run"])
    monkeypatch.setenv("DAGFOUNDRY_REQUEST", json.dumps(extract))

    def trigger_sigterm(_raw, _root):
        signal.raise_signal(signal.SIGTERM)

    with patch("dagfoundry_container.cli.execute", side_effect=trigger_sigterm):
        code = main()
    assert code == 143
    out, err = capsys.readouterr()
    assert out == ""
    assert err.strip() == 'DF_ERROR {"code": "task_terminated"}'
