"""Provider-agnostic SFTP client protocol."""

from collections.abc import Iterator
from contextlib import AbstractContextManager
from typing import Protocol


class SftpClient(Protocol):
    """Stream, fetch, save, and list files over SFTP."""

    def open(
        self,
        remote_path: str,
        *,
        chunk_size: int = 65536,
    ) -> AbstractContextManager[Iterator[bytes]]: ...

    def get(self, remote_path: str) -> bytes: ...

    def save(
        self,
        remote_path: str,
        data: bytes,
        *,
        overwrite: bool = True,
    ) -> bool: ...

    def list_dir(self, remote_path: str = ".") -> list[str]: ...
