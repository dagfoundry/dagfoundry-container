"""Tests for the `tracking.record@1` operation."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure


def _request(arguments: dict[str, object], *, target: str = "tracking_write") -> str:
    return json.dumps(
        {
            "protocol": 1,
            "operation": "tracking.record@1",
            "context": {
                "environment": "pilot",
                "release": "rel-001",
                "dag_id": "customer_etl",
                "run_id": "run-001",
                "task_id": "track",
                "map_index": -1,
                "try_number": 1,
                "attempt_id": "attempt-1",
            },
            "bindings": {"store": "staging", "target": target},
            "arguments": arguments,
            "inputs": {},
        }
    )


def test_catalog_includes_tracking_record() -> None:
    ops = catalog()["operations"]
    assert isinstance(ops, dict)
    assert "tracking.record@1" in ops


def test_tracking_record_upserts_pipeline_run_and_task_attempt(tmp_path: Path) -> None:
    line1 = execute(
        _request(
            {
                "record_kind": "pipeline_run",
                "pipeline_run_id": "run-uuid-1",
                "environment": "pilot",
                "release": "rel-001",
                "dag_id": "customer_etl",
                "airflow_run_id": "run-001",
                "state": "running",
                "started_at": "2026-07-02T10:00:00+00:00",
            }
        ),
        tmp_path,
    )
    assert line1.startswith("DF_RESULT ")
    payload1 = json.loads(line1.removeprefix("DF_RESULT "))
    assert payload1["outputs"]["receipt"]["target"] == "tracking_write"
    assert payload1["metrics"] == {"records_upserted": 1}

    execute(
        _request(
            {
                "record_kind": "task_attempt",
                "pipeline_run_id": "run-uuid-1",
                "attempt_id": "att-uuid-1",
                "task_id": "extract",
                "operation_ref": "database.extract@1",
                "state": "running",
                "started_at": "2026-07-02T10:00:01+00:00",
            }
        ),
        tmp_path,
    )
    execute(
        _request(
            {
                "record_kind": "task_attempt",
                "pipeline_run_id": "run-uuid-1",
                "attempt_id": "att-uuid-1",
                "task_id": "extract",
                "state": "success",
                "finished_at": "2026-07-02T10:00:10+00:00",
            }
        ),
        tmp_path,
    )
    execute(
        _request(
            {
                "record_kind": "pipeline_run",
                "pipeline_run_id": "run-uuid-1",
                "environment": "pilot",
                "dag_id": "customer_etl",
                "airflow_run_id": "run-001",
                "state": "success",
                "finished_at": "2026-07-02T10:00:15+00:00",
            }
        ),
        tmp_path,
    )

    engine = create_engine(f"sqlite:///{(tmp_path / 'tracking.sqlite3').as_posix()}")
    with engine.connect() as conn:
        run_row = conn.execute(
            text(
                "SELECT state, release, started_at, finished_at "
                "FROM df_pipeline_runs WHERE pipeline_run_id = 'run-uuid-1'"
            )
        ).first()
        task_row = conn.execute(
            text(
                "SELECT task_id, operation, state, started_at, finished_at "
                "FROM df_task_attempts WHERE attempt_id = 'att-uuid-1'"
            )
        ).first()
    assert run_row is not None
    assert run_row[0] == "success"
    assert run_row[1] == "rel-001"
    assert run_row[2] is not None and run_row[3] is not None
    assert task_row is not None
    assert task_row[0] == "extract"
    assert task_row[1] == "database.extract@1"
    assert task_row[2] == "success"
    assert task_row[3] is not None and task_row[4] is not None


@pytest.mark.parametrize(
    "auth", [{"auth": {"kind": "url", "url_env": "AUDIT_DB_URL"}}, {"url_env": "AUDIT_DB_URL"}]
)
def test_tracking_record_uses_configured_targets_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, auth: dict[str, object]
) -> None:
    custom_db = tmp_path / "custom_audit.sqlite3"
    targets_file = tmp_path / "targets.json"
    targets_file.write_text(
        json.dumps(
            {
                "audit_db": {
                    **auth,
                    "tables": ["df_pipeline_runs"],
                }
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("DAGFOUNDRY_TARGETS_FILE", str(targets_file))
    monkeypatch.setenv("AUDIT_DB_URL", f"sqlite:///{custom_db.as_posix()}")

    execute(
        _request(
            {
                "record_kind": "pipeline_run",
                "pipeline_run_id": "run-uuid-2",
                "environment": "prod",
                "dag_id": "customer_etl",
                "airflow_run_id": "run-002",
                "state": "failed",
                "error_message": "quality check failed",
            },
            target="audit_db",
        ),
        tmp_path,
    )
    assert custom_db.exists()


def test_tracking_record_rejects_unknown_binding(tmp_path: Path) -> None:
    with pytest.raises(RuntimeFailure) as caught:
        execute(
            _request(
                {
                    "record_kind": "pipeline_run",
                    "pipeline_run_id": "run-uuid-3",
                    "environment": "pilot",
                    "dag_id": "customer_etl",
                    "airflow_run_id": "run-003",
                    "state": "running",
                },
                target="not_configured",
            ),
            tmp_path,
        )
    assert caught.value.code == "unknown_binding"
