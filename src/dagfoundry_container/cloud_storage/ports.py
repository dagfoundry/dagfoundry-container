"""Provider-agnostic object storage interfaces. Never imports cloud SDKs."""

from collections.abc import Iterator
from contextlib import AbstractContextManager
from typing import Protocol

from ..errors import RuntimeFailure


class ObjectNotFound(RuntimeFailure):
    """The provider confirmed that the object does not exist."""

    def __init__(self) -> None:
        super().__init__("source_request_failed")


class ObjectStore(Protocol):
    """Minimal object storage interface implemented by S3, GCS, Azure, and future backends."""

    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> AbstractContextManager[Iterator[bytes]]: ...

    def get(self, key: str, *, version_id: str | None = None) -> bytes:
        """Return the object. Raise ObjectNotFound only when it is confirmed missing.

        Network, permission, and all other errors raise a plain RuntimeFailure.
        """
        ...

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
