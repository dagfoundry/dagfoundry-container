"""SQLAlchemy engine construction strategies shared by SQL extractors and targets."""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from sqlalchemy import URL, Engine, create_engine
from sqlalchemy.engine import make_url

from ..errors import RuntimeFailure
from ..extractors.secrets import SecretResolver
from .contracts import (
    DatabaseAuthConfig,
    DatabaseBasicAuth,
    DatabaseTokenAuth,
    DatabaseUrlAuth,
)

SqlEngineStrategy = Callable[[Any, SecretResolver, str | None], Engine]


class SqlEngineFactory(Protocol):
    def create(
        self,
        config: DatabaseAuthConfig,
        secrets: SecretResolver,
        *,
        database: str | None = None,
    ) -> Engine: ...


def _from_url(
    config: DatabaseUrlAuth,
    secrets: SecretResolver,
    database: str | None,
) -> Engine:
    raw = secrets.get(config.url_env)
    if database is not None:
        return create_engine(make_url(raw).set(database=database), hide_parameters=True)
    return create_engine(raw, hide_parameters=True)


def _from_basic(
    config: DatabaseBasicAuth,
    secrets: SecretResolver,
    database: str | None,
) -> Engine:
    target_db = database if database is not None else config.database
    if not target_db:
        raise RuntimeFailure("invalid_source_config")
    url = URL.create(
        drivername=config.drivername,
        username=secrets.get(config.username_env),
        password=secrets.get(config.password_env),
        host=config.host,
        port=config.port,
        database=target_db,
        query=config.query,
    )
    return create_engine(url, hide_parameters=True)


def _from_token(
    config: DatabaseTokenAuth,
    secrets: SecretResolver,
    database: str | None,
) -> Engine:
    target_db = database if database is not None else config.database
    if not target_db:
        raise RuntimeFailure("invalid_source_config")
    url = URL.create(
        drivername=config.drivername,
        username=config.username,
        password=secrets.get(config.token_env),
        host=config.host,
        port=config.port,
        database=target_db,
        query=config.query,
    )
    return create_engine(url, hide_parameters=True)


def _default_strategies() -> dict[type[Any], SqlEngineStrategy]:
    return {
        DatabaseUrlAuth: _from_url,
        DatabaseBasicAuth: _from_basic,
        DatabaseTokenAuth: _from_token,
    }


@dataclass(frozen=True)
class DefaultSqlEngineFactory:
    strategies: dict[type[Any], SqlEngineStrategy] = field(default_factory=_default_strategies)

    def create(
        self,
        config: DatabaseAuthConfig,
        secrets: SecretResolver,
        *,
        database: str | None = None,
    ) -> Engine:
        strategy = self.strategies.get(type(config))
        if strategy is None:
            raise RuntimeFailure("invalid_source_config")
        return strategy(config, secrets, database)
