"""Driver-free declarative data normalization rule contracts."""

import re
from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from ..primitives import Column, Contract

ColumnStyle = Literal["snake_case", "lower", "upper", "strip"]
CaseMode = Literal["lower", "upper", "title"]
CastTarget = Literal["string", "integer", "float", "boolean", "date", "datetime"]
ArithmeticOp = Literal["add", "sub", "mul", "div"]
OnErrorMode = Literal["fail", "null"]
ScalarValue = str | int | float | bool


class NormalizeColumnsRule(Contract):
    kind: Literal["normalize_columns"]
    style: ColumnStyle = "snake_case"


class RenameRule(Contract):
    kind: Literal["rename"]
    mapping: dict[str, Column] = Field(min_length=1, max_length=256)


class FlattenRule(Contract):
    kind: Literal["flatten"]
    separator: str = Field(default="_", min_length=1, max_length=4)
    max_depth: int = Field(default=8, ge=1, le=32)


class TrimRule(Contract):
    kind: Literal["trim"]
    columns: list[Column] | None = None


class EmptyToNullRule(Contract):
    kind: Literal["empty_to_null"]
    columns: list[Column] | None = None
    null_values: list[str] = Field(
        default_factory=lambda: ["", "null", "NULL", "N/A", "n/a", "None", "none"],
        max_length=64,
    )


class CaseRule(Contract):
    kind: Literal["case"]
    columns: list[Column] = Field(min_length=1, max_length=256)
    mode: CaseMode


class RegexReplaceRule(Contract):
    kind: Literal["regex_replace"]
    column: Column
    pattern: str = Field(min_length=1, max_length=256)
    replacement: str = ""

    @field_validator("pattern")
    @classmethod
    def validate_pattern(cls, pattern: str) -> str:
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError("Invalid regular expression") from exc
        return pattern


class CastRule(Contract):
    kind: Literal["cast"]
    column: Column
    target: CastTarget
    formats: list[str] = Field(default_factory=list, max_length=16)
    on_error: OnErrorMode = "fail"


class FillNullRule(Contract):
    kind: Literal["fill_null"]
    column: Column
    value: ScalarValue


class AddConstantRule(Contract):
    kind: Literal["add_constant"]
    column: Column
    value: ScalarValue | None = None
    overwrite: bool = False


class ConcatRule(Contract):
    kind: Literal["concat"]
    column: Column
    columns: list[Column] = Field(min_length=1, max_length=32)
    separator: str = ""
    skip_nulls: bool = True
    overwrite: bool = False


class CoalesceRule(Contract):
    kind: Literal["coalesce"]
    column: Column
    columns: list[Column] = Field(min_length=1, max_length=32)
    default: ScalarValue | None = None
    overwrite: bool = False


class ComputeRule(Contract):
    kind: Literal["compute"]
    column: Column
    left: Column
    op: ArithmeticOp
    right_column: Column | None = None
    right_value: int | float | None = None
    round_digits: int | None = Field(default=None, ge=0, le=12)
    on_error: OnErrorMode = "fail"
    overwrite: bool = False

    @field_validator("right_value")
    @classmethod
    def reject_bool_operand(cls, value: float | None) -> float | None:
        if isinstance(value, bool):
            raise TypeError("right_value must be numeric, not boolean")
        return value

    @model_validator(mode="after")
    def validate_right_operand(self) -> Self:
        if (self.right_column is None) == (self.right_value is None):
            raise ValueError("Specify exactly one of 'right_column' or 'right_value'")
        return self


NormalizationRule = Annotated[
    NormalizeColumnsRule
    | RenameRule
    | FlattenRule
    | TrimRule
    | EmptyToNullRule
    | CaseRule
    | RegexReplaceRule
    | CastRule
    | FillNullRule
    | AddConstantRule
    | ConcatRule
    | CoalesceRule
    | ComputeRule,
    Field(discriminator="kind"),
]


class Normalization(Contract):
    rules: list[NormalizationRule] = Field(min_length=1, max_length=128)
