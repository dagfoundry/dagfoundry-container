"""Bounded HTTP JSON transport, transient retry/backoff, and response parsing."""

import json
import time
from collections.abc import Callable, Generator, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from typing import Protocol

import httpx

from ..errors import RuntimeFailure
from ..ports import Row
from .auth.http import DefaultHttpAuthBuilder, HttpAuthBuilder
from .contracts import HttpSettings
from .secrets import SecretResolver

MAX_PAGE_BYTES = 8 * 1024 * 1024
MAX_RETRY_AFTER_SECONDS = 30.0
_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})

SleepFn = Callable[[float], None]


def _retry_delay(response: httpx.Response | None, attempt: int, backoff_seconds: float) -> float:
    if response is not None:
        header = response.headers.get("Retry-After")
        if header is not None:
            try:
                return min(max(float(header.strip()), 0.0), MAX_RETRY_AFTER_SECONDS)
            except ValueError:
                pass
    return min(backoff_seconds * (2**attempt), MAX_RETRY_AFTER_SECONDS)


class JsonHttpClient(Protocol):
    """Fetch bounded JSON payloads from an authenticated HTTP session."""

    def fetch(self, url: httpx.URL, payload: Row | None = None) -> object: ...


class HttpSessionFactory(Protocol):
    """Open an authenticated JSON HTTP session scoped to one extraction."""

    def open(
        self,
        settings: HttpSettings,
        secrets: SecretResolver,
    ) -> AbstractContextManager[JsonHttpClient]: ...


@dataclass(frozen=True)
class HttpxJsonClient:
    client: httpx.Client
    max_page_bytes: int = MAX_PAGE_BYTES
    max_retries: int = 0
    backoff_seconds: float = 0.5
    sleep: SleepFn = time.sleep

    def fetch(self, url: httpx.URL, payload: Row | None = None) -> object:
        method = "GET" if payload is None else "POST"
        for attempt in range(self.max_retries + 1):
            try:
                with self.client.stream(method, url, json=payload) as response:
                    if (
                        response.status_code in _RETRYABLE_STATUS_CODES
                        and attempt < self.max_retries
                    ):
                        delay = _retry_delay(response, attempt, self.backoff_seconds)
                        self.sleep(delay)
                        continue
                    response.raise_for_status()
                    body = bytearray()
                    for chunk in response.iter_bytes():
                        if len(body) + len(chunk) > self.max_page_bytes:
                            raise RuntimeFailure("source_page_too_large")
                        body.extend(chunk)
                return json.loads(body)
            except httpx.TransportError as exc:
                if attempt < self.max_retries:
                    self.sleep(_retry_delay(None, attempt, self.backoff_seconds))
                    continue
                raise RuntimeFailure("source_request_failed") from exc
            except httpx.HTTPError as exc:
                raise RuntimeFailure("source_request_failed") from exc
            except (ValueError, RecursionError) as exc:
                raise RuntimeFailure("invalid_source_data") from exc
        raise RuntimeFailure("source_request_failed")


@dataclass(frozen=True)
class HttpxSessionFactory:
    auth_builder: HttpAuthBuilder = field(default_factory=DefaultHttpAuthBuilder)
    max_page_bytes: int = MAX_PAGE_BYTES
    sleep: SleepFn = time.sleep

    @contextmanager
    def open(
        self,
        settings: HttpSettings,
        secrets: SecretResolver,
    ) -> Generator[JsonHttpClient, None, None]:
        auth = self.auth_builder.build(
            settings.resolved_auth(),
            secrets,
            timeout_seconds=settings.timeout_seconds,
        )
        with httpx.Client(
            headers={"Accept": "application/json"},
            auth=auth,
            timeout=settings.timeout_seconds,
            follow_redirects=False,
        ) as client:
            yield HttpxJsonClient(
                client,
                max_page_bytes=self.max_page_bytes,
                max_retries=settings.max_retries,
                backoff_seconds=settings.backoff_seconds,
                sleep=self.sleep,
            )


def select(data: object, path: Sequence[str]) -> object:
    for key in path:
        if not isinstance(data, dict) or key not in data:
            raise RuntimeFailure("invalid_source_data")
        data = data[key]
    return data


def records(data: object) -> Iterator[Row]:
    if not isinstance(data, list):
        raise RuntimeFailure("invalid_source_data")
    for row in data:
        if not isinstance(row, dict):
            raise RuntimeFailure("invalid_source_data")
        yield row
