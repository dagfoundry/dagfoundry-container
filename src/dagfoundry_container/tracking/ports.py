"""Pure-Python port for pipeline run and task attempt recording (no driver imports)."""

from typing import Protocol

from .contracts import TrackingSpec


class TrackingRecorder(Protocol):
    def record(self, spec: TrackingSpec) -> None: ...
