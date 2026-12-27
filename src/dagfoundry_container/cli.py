"""Small process boundary for one request. Never echo a request or raw exception."""

import argparse
import json
import os
import signal
import sys
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType

from pydantic import ValidationError

from .catalog import OPERATIONS, catalog
from .dispatch import dispatch
from .errors import RuntimeFailure
from .local import local_services

REQUEST_LIMIT = 32 * 1024
RESULT_LIMIT = 4 * 1024
_SIGTERM_EXIT_CODE = 143


class _TaskTerminated(BaseException):
    """Raised on SIGTERM so context managers and temp directories unwind cleanly."""


@contextmanager
def _handle_sigterm() -> Generator[None, None, None]:
    sig = getattr(signal, "SIGTERM", None)
    if sig is None:
        yield
        return

    def _on_term(_signum: int, _frame: FrameType | None) -> None:
        raise _TaskTerminated

    try:
        previous = signal.signal(sig, _on_term)
    except ValueError:
        yield
        return
    try:
        yield
    finally:
        signal.signal(sig, previous)


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise RuntimeFailure("invalid_request")
    return data


def execute(raw: str, root: Path) -> str:
    try:
        if len(raw.encode("utf-8")) > REQUEST_LIMIT:
            raise RuntimeFailure("request_too_large")
        data = json.loads(raw, object_pairs_hook=_unique_keys)
        if not isinstance(data, dict) or not isinstance(data.get("operation"), str):
            raise RuntimeFailure("invalid_request")
        if type(data.get("protocol")) is not int or data["protocol"] != 1:
            raise RuntimeFailure("unsupported_protocol")
        spec = OPERATIONS.get(data["operation"])
        if spec is None:
            raise RuntimeFailure("unknown_operation")
        request = spec.request.model_validate(data)
    except (ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_request") from exc

    result = dispatch(spec, request, local_services(request, root))
    line = "DF_RESULT " + result.model_dump_json()
    if len(line.encode("utf-8")) + 1 > RESULT_LIMIT:
        raise RuntimeFailure("result_too_large")
    return line


def main() -> int:
    parser = argparse.ArgumentParser(prog="dagfoundry-container")
    parser.add_argument("command", choices=("run", "catalog"))
    command = parser.parse_args().command
    if command == "catalog":
        print(json.dumps(catalog(), sort_keys=True, indent=2))
        return 0

    exit_code = 1
    try:
        with _handle_sigterm():
            raw = os.environ.get("DAGFOUNDRY_REQUEST", "")
            root = Path(os.environ.get("DAGFOUNDRY_DATA_DIR", ".data"))
            print(execute(raw, root), flush=True)
            return 0
    except _TaskTerminated:
        code = "task_terminated"
        exit_code = _SIGTERM_EXIT_CODE
    except RuntimeFailure as exc:
        code = exc.code
    except ValidationError:
        code = "invalid_result"
    except Exception:  # noqa: BLE001 - last boundary before untrusted logs
        # The provider captures both streams. Driver errors may contain secrets or row data.
        code = "execution_failed"
    print("DF_ERROR " + json.dumps({"code": code}), file=sys.stderr, flush=True)
    return exit_code
