"""Driver-free declarative filter predicate contracts."""

import re
from typing import Annotated, Literal

from pydantic import Field, field_validator

from ..primitives import Column, Contract

ScalarValue = str | int | float | bool
CompareOp = Literal["eq", "ne", "gt", "gte", "lt", "lte"]
TextOp = Literal["contains", "starts_with", "ends_with", "regex"]
MatchMode = Literal["all", "any"]


class CompareCondition(Contract):
    kind: Literal["compare"]
    column: Column
    op: CompareOp
    value: ScalarValue


class InCondition(Contract):
    kind: Literal["in"]
    column: Column
    values: list[ScalarValue] = Field(min_length=1, max_length=256)
    negate: bool = False


class NullCondition(Contract):
    kind: Literal["is_null"]
    column: Column
    negate: bool = False


class TextCondition(Contract):
    kind: Literal["text"]
    column: Column
    op: TextOp
    value: str = Field(min_length=1, max_length=256)
    case_sensitive: bool = True

    @field_validator("value")
    @classmethod
    def validate_regex(cls, value: str, info: object) -> str:
        data = getattr(info, "data", {})
        if isinstance(data, dict) and data.get("op") == "regex":
            try:
                re.compile(value)
            except re.error as exc:
                raise ValueError("Invalid regular expression") from exc
        return value


FilterCondition = Annotated[
    CompareCondition | InCondition | NullCondition | TextCondition,
    Field(discriminator="kind"),
]


class FilterSpec(Contract):
    match: MatchMode = "all"
    conditions: list[FilterCondition] = Field(min_length=1, max_length=128)
    negate: bool = False
