"""Lazy provider registry for cloud object storage backends."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Protocol, cast

from ..dispatch import resolve
from ..errors import RuntimeFailure
from ..extractors.secrets import SecretResolver
from .contracts import CloudStorageConfig
from .ports import ObjectStore

BACKENDS: dict[str, str] = {
    "s3": "dagfoundry_container.cloud_storage.backends.s3:create",
    "gcs": "dagfoundry_container.cloud_storage.backends.gcs:create",
    "azure_blob": "dagfoundry_container.cloud_storage.backends.azure:create",
}


class ObjectStoreFactory(Protocol):
    def create(self, config: CloudStorageConfig, secrets: SecretResolver) -> ObjectStore: ...


@dataclass(frozen=True)
class DefaultObjectStoreFactory:
    backends: Mapping[str, str] = field(default_factory=lambda: BACKENDS)

    def create(self, config: CloudStorageConfig, secrets: SecretResolver) -> ObjectStore:
        target = self.backends.get(config.provider)
        if target is None:
            raise RuntimeFailure("unknown_binding")
        factory = resolve(target)
        return cast(ObjectStore, factory(config, secrets))
