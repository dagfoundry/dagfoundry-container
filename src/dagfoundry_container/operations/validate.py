"""Verify the entire dataset before forwarding its reference."""

from ..contracts import Outcome, ValidateRequest
from ..runtime import Services
from ..validation.registry import DefaultValidationEngineFactory, ValidationEngineFactory

_ENGINES: ValidationEngineFactory = DefaultValidationEngineFactory()


def run(
    request: ValidateRequest,
    services: Services,
    *,
    engines: ValidationEngineFactory = _ENGINES,
) -> Outcome:
    engine = engines.create(request.arguments.engine)
    rows = services.store.read(request.inputs.records.manifest)
    summary = engine.validate(rows, request.arguments.checks)
    return Outcome(
        outputs=request.inputs,
        metrics={"rows_checked": summary.rows_checked, "checks_run": summary.checks_run},
    )
