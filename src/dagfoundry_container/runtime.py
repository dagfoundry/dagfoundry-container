"""Execution scope shared by handlers. A retry keeps its write identity."""

import hashlib
import json
from dataclasses import dataclass
from typing import Protocol

from .contracts import Contract, Request
from .email.ports import EmailTransport
from .ports import Commit, DatasetStore, Extractor, Target
from .reporting.ports import ReportDeliverer
from .reporting.store import ReportStore
from .tracking.ports import TrackingRecorder


def _digest(value: object) -> str:
    serialized = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(serialized.encode()).hexdigest()


def commit_for(request: Request, settings: Contract | None = None) -> Commit:
    context = request.context
    identity = (
        context.environment,
        context.dag_id,
        context.run_id,
        context.task_id,
        context.map_index,
    )
    inputs = request.model_dump(exclude={"context": {"attempt_id", "try_number"}})
    if settings is not None:
        inputs["source_settings"] = settings.model_dump(mode="json")
    return Commit(key=_digest(identity), fingerprint=_digest(inputs))


class Connectors(Protocol):
    @property
    def extractor(self) -> Extractor | None: ...

    @property
    def email_transport(self) -> EmailTransport | None: ...

    @property
    def report_deliverer(self) -> ReportDeliverer | None: ...

    @property
    def tracking_recorder(self) -> TrackingRecorder | None: ...

    def target(self, alias: str) -> Target: ...


@dataclass(frozen=True)
class Services:
    store: DatasetStore
    connectors: Connectors
    commit: Commit
    reports: ReportStore | None = None
