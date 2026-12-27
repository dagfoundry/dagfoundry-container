"""Protocol v1 contracts for recording pipeline run and task attempt state."""

from typing import Literal

from pydantic import Field

from ..primitives import Contract, Identifier

RunState = Literal["queued", "running", "success", "failed"]


class TrackingSpec(Contract):
    """Arguments for `tracking.record@1`."""

    record_kind: Literal["pipeline_run", "task_attempt"]
    pipeline_run_id: Identifier
    state: RunState
    environment: Identifier | None = None
    release: Identifier | None = None
    dag_id: Identifier | None = None
    airflow_run_id: Identifier | None = None
    task_id: Identifier | None = None
    attempt_id: Identifier | None = None
    map_index: int = Field(default=-1, ge=-1)
    try_number: int = Field(default=1, ge=1)
    operation_ref: str | None = None
    data_interval_start: str | None = None
    data_interval_end: str | None = None
    started_at: str | None = None
    finished_at: str | None = None
    outputs_json: str | None = None
    error_message: str | None = None
    database: Identifier | None = None
