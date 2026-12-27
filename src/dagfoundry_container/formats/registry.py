"""Extensible registry mapping FileFormatConfig types to RecordDecoder builders."""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from ..errors import RuntimeFailure
from .contracts import (
    DelimitedFormat,
    FileNormalizationConfig,
    FixedWidthFormat,
    JsonFormat,
    JsonlFormat,
)
from .decoders import (
    MAX_JSON_BYTES,
    MAX_LINE_BYTES,
    DelimitedDecoder,
    FixedWidthDecoder,
    JsonDecoder,
    JsonlDecoder,
)
from .ports import RecordDecoder

DecoderBuilder = Callable[[FileNormalizationConfig, Any, int], RecordDecoder]


class DecoderFactory(Protocol):
    def create(
        self,
        config: FileNormalizationConfig,
        *,
        max_line_bytes: int = MAX_LINE_BYTES,
    ) -> RecordDecoder: ...


def _default_builders() -> dict[type[Any], DecoderBuilder]:
    return {
        JsonlFormat: lambda cfg, fmt, limit: JsonlDecoder(cfg, fmt, max_line_bytes=limit),
        DelimitedFormat: lambda cfg, fmt, limit: DelimitedDecoder(cfg, fmt, max_line_bytes=limit),
        JsonFormat: lambda cfg, fmt, _limit: JsonDecoder(cfg, fmt, max_json_bytes=MAX_JSON_BYTES),
        FixedWidthFormat: lambda cfg, fmt, limit: FixedWidthDecoder(cfg, fmt, max_line_bytes=limit),
    }


@dataclass(frozen=True)
class DefaultDecoderFactory:
    builders: dict[type[Any], DecoderBuilder] = field(default_factory=_default_builders)

    def create(
        self,
        config: FileNormalizationConfig,
        *,
        max_line_bytes: int = MAX_LINE_BYTES,
    ) -> RecordDecoder:
        builder = self.builders.get(type(config.format))
        if builder is None:
            raise RuntimeFailure("invalid_source_config")
        return builder(config, config.format, max_line_bytes)
