"""Streaming pipeline executing ordered RowNormalizer rules."""

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import NormalizationRule
from .ports import RowNormalizer
from .rules import RuleBuilder, default_rule_builders


@dataclass(frozen=True)
class NormalizationPipeline:
    builders: dict[type[Any], RuleBuilder] = field(default_factory=default_rule_builders)

    def build(self, rules: Sequence[NormalizationRule]) -> tuple[RowNormalizer, ...]:
        compiled: list[RowNormalizer] = []
        for rule in rules:
            builder = self.builders.get(type(rule))
            if builder is None:
                raise RuntimeFailure("invalid_request")
            compiled.append(builder(rule))
        return tuple(compiled)

    def apply(self, rows: Iterable[Row], rules: Sequence[NormalizationRule]) -> Iterator[Row]:
        normalizers = self.build(rules)
        for row in rows:
            current = row
            for normalizer in normalizers:
                current = normalizer.apply(current)
            yield current
