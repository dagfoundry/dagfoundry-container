"""Driver-free contracts for dataset joins and aggregations."""

from typing import Literal, Self

from pydantic import Field, model_validator

from ..primitives import Column, Contract

JoinType = Literal["inner", "left", "right", "full"]
AggregateOp = Literal["sum", "count", "count_distinct", "avg", "min", "max"]


class JoinSpec(Contract):
    how: JoinType = "inner"
    left_on: list[Column] = Field(min_length=1, max_length=16)
    right_on: list[Column] = Field(min_length=1, max_length=16)
    right_prefix: str = Field(default="right_", min_length=1, max_length=32)
    max_right_rows: int = Field(default=500_000, ge=1, le=5_000_000)

    @model_validator(mode="after")
    def validate_keys(self) -> Self:
        if len(self.left_on) != len(self.right_on):
            raise ValueError("'left_on' and 'right_on' must have the same length")
        if len(set(self.left_on)) != len(self.left_on) or len(set(self.right_on)) != len(
            self.right_on
        ):
            raise ValueError("Join keys cannot contain duplicates")
        return self


class AggregateMetric(Contract):
    name: Column
    op: AggregateOp
    column: Column | None = None
    round_digits: int | None = Field(default=None, ge=0, le=12)

    @model_validator(mode="after")
    def validate_column(self) -> Self:
        if self.op != "count" and self.column is None:
            raise ValueError("'column' is required for non-count aggregations")
        return self


class AggregateSpec(Contract):
    group_by: list[Column] = Field(default_factory=list, max_length=32)
    metrics: list[AggregateMetric] = Field(min_length=1, max_length=64)
    max_groups: int = Field(default=500_000, ge=1, le=5_000_000)

    @model_validator(mode="after")
    def validate_names(self) -> Self:
        if len(set(self.group_by)) != len(self.group_by):
            raise ValueError("Duplicate columns in 'group_by'")
        metric_names = [m.name for m in self.metrics]
        if len(set(metric_names)) != len(metric_names):
            raise ValueError("Duplicate metric output names")
        if set(self.group_by).intersection(metric_names):
            raise ValueError("Metric names cannot collide with 'group_by' columns")
        return self
