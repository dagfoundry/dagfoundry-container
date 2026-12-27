"""Driver-free SQL authentication, query argument, and target contracts."""

from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..primitives import Column, Contract, Identifier

EnvName = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
Name = Annotated[str, Field(min_length=1)]
QueryParamValue = str | int | float | bool | None


class DatabaseUrlAuth(Contract):
    kind: Literal["url"] = "url"
    url_env: EnvName


class DatabaseBasicAuth(Contract):
    kind: Literal["basic"] = "basic"
    drivername: Name
    host: Name
    port: int | None = Field(default=None, ge=1, le=65535)
    database: Identifier | None = None
    username_env: EnvName
    password_env: EnvName
    query: dict[Name, str] = Field(default_factory=dict)


class DatabaseTokenAuth(Contract):
    kind: Literal["token"] = "token"
    drivername: Name
    host: Name
    port: int | None = Field(default=None, ge=1, le=65535)
    database: Identifier | None = None
    username: Name
    token_env: EnvName
    query: dict[Name, str] = Field(default_factory=dict)


DatabaseAuthConfig = Annotated[
    DatabaseUrlAuth | DatabaseBasicAuth | DatabaseTokenAuth,
    Field(discriminator="kind"),
]


class DatabaseExtractArgs(Contract):
    database: Identifier | None = None
    table: Identifier | None = None
    query: Identifier | None = None
    params: dict[Column, QueryParamValue] = Field(default_factory=dict, max_length=64)

    @model_validator(mode="after")
    def validate_selection(self) -> Self:
        if (self.table is None) == (self.query is None):
            raise ValueError("Specify exactly one of 'table' or 'query'")
        if self.table is not None and self.params:
            raise ValueError("'params' is only allowed with 'query'")
        return self


class SqlTargetConfig(Contract):
    auth: DatabaseAuthConfig | None = None
    url_env: EnvName | None = None
    databases: list[Identifier] = Field(default_factory=list)
    tables: list[Column] = Field(min_length=1)
    receipts_table: Column = "dagfoundry_receipts"
    batch_size: int = Field(default=1000, ge=1, le=100_000)

    @model_validator(mode="after")
    def validate_auth(self) -> Self:
        if (self.auth is None) == (self.url_env is None):
            raise ValueError("Specify exactly one of 'auth' or 'url_env'")
        return self

    def resolved_auth(self) -> DatabaseAuthConfig:
        if self.auth is not None:
            return self.auth
        assert self.url_env is not None
        return DatabaseUrlAuth(url_env=self.url_env)
