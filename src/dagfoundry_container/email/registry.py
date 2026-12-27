"""Lazy provider registry for extensible email transports."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol, cast

from ..dispatch import resolve
from ..errors import RuntimeFailure
from ..extractors.secrets import SecretResolver
from .contracts import EmailTransportConfig
from .ports import EmailTransport

BACKENDS: dict[str, str] = {
    "smtp": "dagfoundry_container.email.backends.smtp:create",
}


class EmailTransportFactory(Protocol):
    def create(
        self,
        config: EmailTransportConfig,
        secrets: SecretResolver,
    ) -> EmailTransport: ...


@dataclass(frozen=True)
class DefaultEmailTransportFactory:
    backends: Mapping[str, str] = field(default_factory=lambda: BACKENDS)

    def create(
        self,
        config: EmailTransportConfig,
        secrets: SecretResolver,
    ) -> EmailTransport:
        target = self.backends.get(config.provider)
        if target is None:
            raise RuntimeFailure("unknown_binding")
        factory = resolve(target)
        return cast(EmailTransport, factory(config, secrets))
