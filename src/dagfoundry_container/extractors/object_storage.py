"""Stream and normalize objects from any cloud ObjectStore into Row dictionaries."""

from collections.abc import Generator
from dataclasses import dataclass, field

from ..cloud_storage.registry import DefaultObjectStoreFactory, ObjectStoreFactory
from ..contracts import Empty
from ..formats.decoders import MAX_LINE_BYTES
from ..formats.registry import DecoderFactory, DefaultDecoderFactory
from ..ports import Row
from .contracts import ObjectStorageExtractorSettings
from .secrets import EnvSecretResolver, SecretResolver


@dataclass(frozen=True)
class ObjectStorageExtractor:
    settings: ObjectStorageExtractorSettings
    arguments: Empty
    secrets: SecretResolver = field(default_factory=EnvSecretResolver)
    stores: ObjectStoreFactory = field(default_factory=DefaultObjectStoreFactory)
    decoders: DecoderFactory = field(default_factory=DefaultDecoderFactory)
    max_line_bytes: int = MAX_LINE_BYTES

    def extract(self) -> Generator[Row, None, None]:
        store = self.stores.create(self.settings.to_storage_config(), self.secrets)
        decoder = self.decoders.create(self.settings.file, max_line_bytes=self.max_line_bytes)
        with store.open(
            self.settings.object_key,
            version_id=self.settings.version_id,
        ) as chunks:
            yield from decoder.decode(chunks)


__all__ = ["MAX_LINE_BYTES", "ObjectStorageExtractor"]
