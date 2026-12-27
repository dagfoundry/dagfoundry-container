"""Secret resolution abstractions for extractors. Never imports connector drivers."""

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from ..errors import RuntimeFailure


class SecretResolver(Protocol):
    """Resolve a named secret reference without exposing how secrets are stored."""

    def get(self, name: str) -> str: ...


@dataclass(frozen=True)
class EnvSecretResolver:
    """Resolve secrets from process environment variables."""

    def get(self, name: str) -> str:
        value = os.getenv(name)
        if not value:
            raise RuntimeFailure("missing_source_secret")
        return value


@dataclass(frozen=True)
class FileSecretResolver:
    """Resolve secrets from read-only files under a trusted directory."""

    root: Path

    def get(self, name: str) -> str:
        base = self.root.resolve()
        candidate = (base / name).resolve()
        if candidate.parent != base:
            raise RuntimeFailure("missing_source_secret")
        try:
            value = candidate.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise RuntimeFailure("missing_source_secret") from exc
        if not value:
            raise RuntimeFailure("missing_source_secret")
        return value


@dataclass(frozen=True)
class CompositeSecretResolver:
    """Try resolvers in order and return the first matching secret."""

    resolvers: tuple[SecretResolver, ...]

    def get(self, name: str) -> str:
        for resolver in self.resolvers:
            try:
                return resolver.get(name)
            except RuntimeFailure:
                continue
        raise RuntimeFailure("missing_source_secret")
