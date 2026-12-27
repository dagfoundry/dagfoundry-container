"""Resolve trusted targets only after validating the public task contract."""

import importlib
from collections.abc import Callable
from typing import Any, cast

from .catalog import Operation
from .contracts import Outcome, Request, Result
from .errors import RuntimeFailure
from .runtime import Services


def resolve(target: str) -> Callable[..., Any]:
    """Target is an image-owned module:callable, never a request field."""
    module_name, _, attribute = target.partition(":")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc
    function = getattr(module, attribute, None)
    if not callable(function):
        raise RuntimeFailure("invalid_component")
    return cast(Callable[..., Any], function)


def dispatch(spec: Operation, request: Request, services: Services) -> Result:
    handler = resolve(spec.handler)
    outcome = handler(request, services)
    if not isinstance(outcome, Outcome) or not isinstance(outcome.outputs, spec.outputs):
        raise RuntimeFailure("invalid_result")
    return Result(
        protocol=request.protocol,
        operation=request.operation,
        attempt_id=request.context.attempt_id,
        outputs=outcome.outputs,
        metrics=outcome.metrics,
    )
