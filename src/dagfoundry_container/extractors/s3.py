"""S3 extractor backed by the shared ObjectStorageExtractor."""

from dataclasses import dataclass

from .contracts import S3Settings
from .object_storage import MAX_LINE_BYTES, ObjectStorageExtractor


@dataclass(frozen=True)
class S3Extractor(ObjectStorageExtractor):
    settings: S3Settings


__all__ = ["MAX_LINE_BYTES", "S3Extractor"]
