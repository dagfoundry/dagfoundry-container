"""SQLAlchemy recorder for `tracking.record@1`."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
    Column,
    DateTime,
    Engine,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    select,
)

from ..errors import RuntimeFailure
from .contracts import TrackingSpec

_METADATA = MetaData()

_PIPELINE_RUNS = Table(
    "df_pipeline_runs",
    _METADATA,
    Column("pipeline_run_id", String(64), primary_key=True),
    Column("environment", String(128), nullable=False, index=True),
    Column("release", String(128), nullable=True),
    Column("dag_id", String(250), nullable=False, index=True),
    Column("airflow_run_id", String(250), nullable=False),
    Column("state", String(32), nullable=False, index=True),
    Column("data_interval_start", DateTime(timezone=True), nullable=True),
    Column("data_interval_end", DateTime(timezone=True), nullable=True),
    Column("started_at", DateTime(timezone=True), nullable=True),
    Column("finished_at", DateTime(timezone=True), nullable=True),
    Column("error_message", Text, nullable=True),
)

_TASK_ATTEMPTS = Table(
    "df_task_attempts",
    _METADATA,
    Column("attempt_id", String(64), primary_key=True),
    Column(
        "pipeline_run_id",
        String(64),
        ForeignKey("df_pipeline_runs.pipeline_run_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    ),
    Column("task_id", String(250), nullable=False),
    Column("map_index", Integer, nullable=False, default=-1),
    Column("try_number", Integer, nullable=False, default=1),
    Column("operation", String(250), nullable=True),
    Column("state", String(32), nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=True),
    Column("finished_at", DateTime(timezone=True), nullable=True),
    Column("outputs_json", Text, nullable=True),
    Column("error_message", Text, nullable=True),
)


def _parse_dt(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise RuntimeFailure("invalid_request") from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


class SqlTrackingRecorder:
    """Upsert pipeline run and task attempt records into a SQL database."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine
        _METADATA.create_all(self._engine)

    def record(self, spec: TrackingSpec) -> None:
        if spec.record_kind == "pipeline_run":
            self._upsert_pipeline_run(spec)
        else:
            self._upsert_task_attempt(spec)

    def _upsert_pipeline_run(self, spec: TrackingSpec) -> None:
        if not spec.environment or not spec.dag_id or not spec.airflow_run_id:
            raise RuntimeFailure("invalid_request")
        with self._engine.begin() as conn:
            existing = (
                conn.execute(
                    select(_PIPELINE_RUNS).where(
                        _PIPELINE_RUNS.c.pipeline_run_id == spec.pipeline_run_id
                    )
                )
                .mappings()
                .first()
            )
            started_at = _parse_dt(spec.started_at)
            finished_at = _parse_dt(spec.finished_at)
            values: dict[str, Any] = {
                "environment": spec.environment,
                "release": spec.release
                if spec.release is not None
                else (existing["release"] if existing else None),
                "dag_id": spec.dag_id,
                "airflow_run_id": spec.airflow_run_id,
                "state": spec.state,
                "data_interval_start": _parse_dt(spec.data_interval_start)
                if spec.data_interval_start is not None
                else (existing["data_interval_start"] if existing else None),
                "data_interval_end": _parse_dt(spec.data_interval_end)
                if spec.data_interval_end is not None
                else (existing["data_interval_end"] if existing else None),
                "started_at": (
                    existing["started_at"] if existing and existing["started_at"] else None
                )
                or started_at,
                "finished_at": finished_at
                if finished_at is not None
                else (existing["finished_at"] if existing else None),
                "error_message": spec.error_message
                if spec.error_message is not None
                else (existing["error_message"] if existing else None),
            }
            if existing is None:
                conn.execute(
                    _PIPELINE_RUNS.insert().values(pipeline_run_id=spec.pipeline_run_id, **values)
                )
            else:
                conn.execute(
                    _PIPELINE_RUNS.update()
                    .where(_PIPELINE_RUNS.c.pipeline_run_id == spec.pipeline_run_id)
                    .values(**values)
                )

    def _upsert_task_attempt(self, spec: TrackingSpec) -> None:
        if not spec.attempt_id or not spec.task_id:
            raise RuntimeFailure("invalid_request")
        with self._engine.begin() as conn:
            existing = (
                conn.execute(
                    select(_TASK_ATTEMPTS).where(_TASK_ATTEMPTS.c.attempt_id == spec.attempt_id)
                )
                .mappings()
                .first()
            )
            started_at = _parse_dt(spec.started_at)
            finished_at = _parse_dt(spec.finished_at)
            values: dict[str, Any] = {
                "pipeline_run_id": spec.pipeline_run_id,
                "task_id": spec.task_id,
                "map_index": spec.map_index,
                "try_number": spec.try_number,
                "operation": spec.operation_ref
                if spec.operation_ref is not None
                else (existing["operation"] if existing else None),
                "state": spec.state,
                "started_at": (
                    existing["started_at"] if existing and existing["started_at"] else None
                )
                or started_at,
                "finished_at": finished_at
                if finished_at is not None
                else (existing["finished_at"] if existing else None),
                "outputs_json": spec.outputs_json
                if spec.outputs_json is not None
                else (existing["outputs_json"] if existing else None),
                "error_message": spec.error_message
                if spec.error_message is not None
                else (existing["error_message"] if existing else None),
            }
            if existing is None:
                conn.execute(_TASK_ATTEMPTS.insert().values(attempt_id=spec.attempt_id, **values))
            else:
                conn.execute(
                    _TASK_ATTEMPTS.update()
                    .where(_TASK_ATTEMPTS.c.attempt_id == spec.attempt_id)
                    .values(**values)
                )
