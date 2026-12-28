"""Driver-free contracts for stored procedures."""

import re
from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from ...primitives import Column, Contract, Identifier
from ..contracts import DatabaseAuthConfig, DatabaseUrlAuth, EnvName, QueryParamValue

_CALL = re.compile(r"EXEC(?:UTE)?\s+[\[\w]", re.IGNORECASE)
_QUOTED = re.compile(r"'(?:''|[^'])*'|\[[^\]]*\]|\"[^\"]*\"")


class ProcedureArgs(Contract):
    procedure: Identifier
    params: dict[Column, QueryParamValue] = Field(default_factory=dict, max_length=64)
    database: Identifier | None = None


class ProcedureResultArgs(Contract):
    result: Column


class Procedure(Contract):
    """`results` names every result of the procedure, in the order that it returns them."""

    call: Annotated[str, Field(min_length=1)]
    results: list[Column] = Field(min_length=1, max_length=64)

    @field_validator("call")
    @classmethod
    def validate_call(cls, call: str) -> str:
        if not _CALL.match(call.strip()):
            raise ValueError("'call' must start with EXEC and a procedure name")
        if ";" in _QUOTED.sub("", call):
            raise ValueError("'call' must be one statement without ';'")
        return call.strip()

    @field_validator("results")
    @classmethod
    def validate_results(cls, results: list[str]) -> list[str]:
        if len(set(results)) != len(results):
            raise ValueError("'results' must be unique")
        return results


class ProcedureSettings(Contract):
    auth: DatabaseAuthConfig | None = None
    url_env: EnvName | None = None
    databases: list[Identifier] = Field(default_factory=list)
    procedures: dict[Identifier, Procedure] = Field(min_length=1)
    decimals: Literal["number", "text"] = "number"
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
