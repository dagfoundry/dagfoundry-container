"""Provider-agnostic object storage interfaces. Never imports cloud SDKs."""

from collections.abc import Iterator
from contextlib import AbstractContextManager
from typing import Protocol


class ObjectStore(Protocol):
    """Minimal object storage interface implemented by S3, GCS, Azure, and future backends."""

    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> AbstractContextManager[Iterator[bytes]]: ...

    def get(self, key: str, *, version_id: str | None = None) -> bytes: ...

    def save(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = True,
    ) -> bool:
        """Save bytes under key. With overwrite=False, returns False if key already exists."""
        ...
