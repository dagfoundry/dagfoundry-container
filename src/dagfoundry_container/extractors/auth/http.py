"""HTTP authentication strategies shared by REST and GraphQL extractors."""

import json
from collections.abc import Callable, Generator
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx

from ...errors import RuntimeFailure
from ..contracts import (
    ApiKeyAuth,
    BasicAuth,
    BearerAuth,
    HttpAuthConfig,
    NoAuth,
    OAuth2ClientCredentialsAuth,
)
from ..secrets import SecretResolver

MAX_TOKEN_BYTES = 1 * 1024 * 1024


class BearerHttpAuth(httpx.Auth):
    def __init__(self, token: str) -> None:
        self._header = f"Bearer {token}"

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.headers["Authorization"] = self._header
        yield request


class ApiKeyHttpAuth(httpx.Auth):
    def __init__(
        self,
        *,
        name: str,
        value: str,
        location: str,
        prefix: str | None = None,
    ) -> None:
        self._name = name
        self._value = f"{prefix} {value}" if prefix else value
        self._location = location

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        if self._location == "header":
            request.headers[self._name] = self._value
        else:
            request.url = request.url.copy_set_param(self._name, self._value)
        yield request


class OAuth2ClientCredentialsHttpAuth(httpx.Auth):
    """Fetch a bearer token via OAuth2 client_credentials and refresh once on 401."""

    def __init__(
        self,
        *,
        token_url: str,
        client_id: str,
        client_secret: str,
        scope: str | None = None,
        audience: str | None = None,
        timeout_seconds: int = 30,
    ) -> None:
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope
        self._audience = audience
        self._timeout_seconds = timeout_seconds
        self._token: str | None = None

    def _fetch_token(self) -> str:
        form: dict[str, str] = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret,
        }
        if self._scope:
            form["scope"] = self._scope
        if self._audience:
            form["audience"] = self._audience
        try:
            with (
                httpx.Client(
                    headers={"Accept": "application/json"},
                    timeout=self._timeout_seconds,
                    follow_redirects=False,
                ) as client,
                client.stream("POST", self._token_url, data=form) as response,
            ):
                response.raise_for_status()
                body = bytearray()
                for chunk in response.iter_bytes():
                    if len(body) + len(chunk) > MAX_TOKEN_BYTES:
                        raise RuntimeFailure("source_page_too_large")
                    body.extend(chunk)
            payload = json.loads(body)
        except httpx.HTTPError as exc:
            raise RuntimeFailure("source_request_failed") from exc
        except (ValueError, RecursionError) as exc:
            raise RuntimeFailure("invalid_source_data") from exc

        if not isinstance(payload, dict):
            raise RuntimeFailure("invalid_source_data")
        token = payload.get("access_token")
        if not isinstance(token, str) or not token:
            raise RuntimeFailure("invalid_source_data")
        return token

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        if self._token is None:
            self._token = self._fetch_token()
        request.headers["Authorization"] = f"Bearer {self._token}"
        response = yield request
        if response.status_code == 401:
            self._token = self._fetch_token()
            request.headers["Authorization"] = f"Bearer {self._token}"
            yield request


HttpAuthStrategy = Callable[[Any, SecretResolver, int], httpx.Auth | None]


class HttpAuthBuilder(Protocol):
    def build(
        self,
        config: HttpAuthConfig,
        secrets: SecretResolver,
        *,
        timeout_seconds: int = 30,
    ) -> httpx.Auth | None: ...


def _build_none(_config: NoAuth, _secrets: SecretResolver, _timeout: int) -> httpx.Auth | None:
    return None


def _build_bearer(config: BearerAuth, secrets: SecretResolver, _timeout: int) -> httpx.Auth:
    return BearerHttpAuth(secrets.get(config.token_env))


def _build_api_key(config: ApiKeyAuth, secrets: SecretResolver, _timeout: int) -> httpx.Auth:
    return ApiKeyHttpAuth(
        name=config.name,
        value=secrets.get(config.key_env),
        location=config.location,
        prefix=config.prefix,
    )


def _build_basic(config: BasicAuth, secrets: SecretResolver, _timeout: int) -> httpx.Auth:
    return httpx.BasicAuth(
        username=secrets.get(config.username_env),
        password=secrets.get(config.password_env),
    )


def _build_oauth2(
    config: OAuth2ClientCredentialsAuth,
    secrets: SecretResolver,
    timeout_seconds: int,
) -> httpx.Auth:
    return OAuth2ClientCredentialsHttpAuth(
        token_url=str(config.token_url),
        client_id=secrets.get(config.client_id_env),
        client_secret=secrets.get(config.client_secret_env),
        scope=config.scope,
        audience=config.audience,
        timeout_seconds=timeout_seconds,
    )


def _default_strategies() -> dict[type[Any], HttpAuthStrategy]:
    return {
        NoAuth: _build_none,
        BearerAuth: _build_bearer,
        ApiKeyAuth: _build_api_key,
        BasicAuth: _build_basic,
        OAuth2ClientCredentialsAuth: _build_oauth2,
    }


@dataclass(frozen=True)
class DefaultHttpAuthBuilder:
    strategies: dict[type[Any], HttpAuthStrategy] = field(default_factory=_default_strategies)

    def build(
        self,
        config: HttpAuthConfig,
        secrets: SecretResolver,
        *,
        timeout_seconds: int = 30,
    ) -> httpx.Auth | None:
        strategy = self.strategies.get(type(config))
        if strategy is None:
            raise RuntimeFailure("invalid_source_config")
        return strategy(config, secrets, timeout_seconds)
