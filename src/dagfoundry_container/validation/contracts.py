"""Driver-free declarative validation check contracts."""

import re
from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from ..primitives import Column, Contract

ValidationEngineName = Literal["python", "duckdb", "polars"]
ColumnTypeName = Literal["string", "integer", "number", "boolean"]
ScalarValue = str | int | float | bool


class NotNull(Contract):
    kind: Literal["not_null"]
    column: Column


class Unique(Contract):
    kind: Literal["unique"]
    columns: list[Column] = Field(min_length=1, max_length=16)


class AcceptedValues(Contract):
    kind: Literal["accepted_values"]
    column: Column
    values: list[ScalarValue] = Field(min_length=1, max_length=256)
    allow_null: bool = True


class RangeCheck(Contract):
    kind: Literal["range"]
    column: Column
    min: int | float | None = None
    max: int | float | None = None
    allow_null: bool = True

    @model_validator(mode="after")
    def validate_bounds(self) -> Self:
        if self.min is None and self.max is None:
            raise ValueError("Specify at least one of 'min' or 'max'")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("'min' cannot exceed 'max'")
        return self


class RegexCheck(Contract):
    kind: Literal["regex"]
    column: Column
    pattern: str = Field(min_length=1, max_length=256)
    allow_null: bool = True

    @field_validator("pattern")
    @classmethod
    def validate_pattern(cls, pattern: str) -> str:
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError("Invalid regular expression") from exc
        return pattern


class LengthCheck(Contract):
    kind: Literal["length"]
    column: Column
    min: int | None = Field(default=None, ge=0)
    max: int | None = Field(default=None, ge=0)
    allow_null: bool = True

    @model_validator(mode="after")
    def validate_bounds(self) -> Self:
        if self.min is None and self.max is None:
            raise ValueError("Specify at least one of 'min' or 'max'")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("'min' cannot exceed 'max'")
        return self


class ColumnTypeCheck(Contract):
    kind: Literal["column_type"]
    column: Column
    expected: ColumnTypeName
    allow_null: bool = True


class RowCountCheck(Contract):
    kind: Literal["row_count"]
    min: int | None = Field(default=None, ge=0)
    max: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def validate_bounds(self) -> Self:
        if self.min is None and self.max is None:
            raise ValueError("Specify at least one of 'min' or 'max'")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError("'min' cannot exceed 'max'")
        return self


Check = Annotated[
    NotNull
    | Unique
    | AcceptedValues
    | RangeCheck
    | RegexCheck
    | LengthCheck
    | ColumnTypeCheck
    | RowCountCheck,
    Field(discriminator="kind"),
]


class Validation(Contract):
    engine: ValidationEngineName = "python"
    checks: list[Check] = Field(default_factory=list, max_length=128)
