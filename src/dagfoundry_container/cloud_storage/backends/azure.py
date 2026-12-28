"""Azure Blob Storage ObjectStore backend (optional azure-storage-blob dependency)."""

import importlib
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from ...errors import RuntimeFailure
from ...extractors.secrets import SecretResolver
from ..contracts import (
    AzureAccountKeyAuth,
    AzureBlobStorageConfig,
    AzureConnectionStringAuth,
    AzureSasTokenAuth,
    DefaultCloudAuth,
)
from ..ports import ObjectNotFound

AzureContainerClientFactory = Callable[[], Any]


def _load_azure_blob() -> Any:
    try:
        return importlib.import_module("azure.storage.blob")
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc


def _is_already_exists(exc: Exception) -> bool:
    return type(exc).__name__ == "ResourceExistsError" or getattr(exc, "status_code", None) == 409


def _is_not_found(exc: Exception) -> bool:
    # A missing container is also a 404, so compare the code and not the status.
    return getattr(exc, "error_code", None) == "BlobNotFound"


def _content_settings(content_type: str) -> Any:
    try:
        blob_mod = importlib.import_module("azure.storage.blob")
    except ImportError:
        return None
    return blob_mod.ContentSettings(content_type=content_type)


@dataclass(frozen=True)
class AzureBlobObjectStore:
    container_client_factory: AzureContainerClientFactory

    @contextmanager
    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> Generator[Iterator[bytes], None, None]:
        _ = chunk_size
        container = self.container_client_factory()
        try:
            blob = container.get_blob_client(key)
            kwargs: dict[str, Any] = {}
            if version_id is not None:
                kwargs["version_id"] = version_id
            downloader = blob.download_blob(**kwargs)
            yield downloader.chunks()
        except RuntimeFailure:
            raise
        except Exception as exc:
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            close = getattr(container, "close", None)
            if callable(close):
                close()

    def get(self, key: str, *, version_id: str | None = None) -> bytes:
        container = self.container_client_factory()
        try:
            blob = container.get_blob_client(key)
            kwargs: dict[str, Any] = {}
            if version_id is not None:
                kwargs["version_id"] = version_id
            data: bytes = blob.download_blob(**kwargs).readall()
            return data
        except RuntimeFailure:
            raise
        except Exception as exc:
            if _is_not_found(exc):
                raise ObjectNotFound() from exc
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            close = getattr(container, "close", None)
            if callable(close):
                close()

    def save(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = True,
    ) -> bool:
        container = self.container_client_factory()
        try:
            blob = container.get_blob_client(key)
            kwargs: dict[str, Any] = {"overwrite": overwrite}
            settings = _content_settings(content_type)
            if settings is not None:
                kwargs["content_settings"] = settings
            blob.upload_blob(data, **kwargs)
            return True
        except RuntimeFailure:
            raise
        except Exception as exc:
            if not overwrite and _is_already_exists(exc):
                return False
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            close = getattr(container, "close", None)
            if callable(close):
                close()


def create(config: AzureBlobStorageConfig, secrets: SecretResolver) -> AzureBlobObjectStore:
    def make_container_client() -> Any:
        blob_mod = _load_azure_blob()
        auth = config.auth
        if isinstance(auth, AzureConnectionStringAuth):
            conn_str = secrets.get(auth.connection_string_env)
            return blob_mod.ContainerClient.from_connection_string(
                conn_str, container_name=config.container
            )
        credential: Any
        if isinstance(auth, DefaultCloudAuth):
            try:
                identity = importlib.import_module("azure.identity")
            except ImportError as exc:
                raise RuntimeFailure("component_unavailable") from exc
            credential = identity.DefaultAzureCredential()
        elif isinstance(auth, AzureSasTokenAuth):
            credential = secrets.get(auth.sas_token_env)
        elif isinstance(auth, AzureAccountKeyAuth):
            credential = secrets.get(auth.account_key_env)
        else:
            raise RuntimeFailure("invalid_source_config")
        return blob_mod.ContainerClient(
            account_url=str(config.account_url),
            container_name=config.container,
            credential=credential,
        )

    return AzureBlobObjectStore(container_client_factory=make_container_client)
