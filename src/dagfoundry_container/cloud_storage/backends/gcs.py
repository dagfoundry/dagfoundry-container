"""Google Cloud Storage ObjectStore backend (optional google-cloud-storage dependency)."""

import importlib
import json
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from ...errors import RuntimeFailure
from ...extractors.secrets import SecretResolver
from ..contracts import DefaultCloudAuth, GcsServiceAccountAuth, GCSStorageConfig
from ..ports import ObjectNotFound

GCSClientFactory = Callable[[], Any]


def _load_gcs() -> tuple[Any, Any]:
    try:
        storage = importlib.import_module("google.cloud.storage")
        exceptions = importlib.import_module("google.api_core.exceptions")
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc
    return storage, exceptions


def _parse_generation(version_id: str | None) -> int | None:
    if version_id is None:
        return None
    try:
        return int(version_id)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc


def _is_precondition_failed(exc: Exception) -> bool:
    return type(exc).__name__ == "PreconditionFailed" or getattr(exc, "code", None) == 412


def _is_not_found(exc: Exception) -> bool:
    # GCS has no separate code for a missing bucket. Saving to it fails as well.
    return type(exc).__name__ == "NotFound" or getattr(exc, "code", None) == 404


def _iter_reader(reader: Any, chunk_size: int) -> Iterator[bytes]:
    while True:
        chunk = reader.read(chunk_size)
        if not chunk:
            return
        yield chunk


@dataclass(frozen=True)
class GCSObjectStore:
    bucket: str
    client_factory: GCSClientFactory

    def _blob(self, client: Any, key: str, version_id: str | None = None) -> Any:
        generation = _parse_generation(version_id)
        bucket = client.bucket(self.bucket)
        return bucket.blob(key, generation=generation)

    @contextmanager
    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> Generator[Iterator[bytes], None, None]:
        client = self.client_factory()
        try:
            blob = self._blob(client, key, version_id)
            with blob.open("rb") as reader:
                yield _iter_reader(reader, chunk_size)
        except RuntimeFailure:
            raise
        except Exception as exc:
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            close = getattr(client, "close", None)
            if callable(close):
                close()

    def get(self, key: str, *, version_id: str | None = None) -> bytes:
        client = self.client_factory()
        try:
            blob = self._blob(client, key, version_id)
            data: bytes = blob.download_as_bytes()
            return data
        except RuntimeFailure:
            raise
        except Exception as exc:
            if _is_not_found(exc):
                raise ObjectNotFound() from exc
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            close = getattr(client, "close", None)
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
        client = self.client_factory()
        try:
            blob = self._blob(client, key)
            kwargs: dict[str, Any] = {"content_type": content_type}
            if not overwrite:
                kwargs["if_generation_match"] = 0
            blob.upload_from_string(data, **kwargs)
            return True
        except RuntimeFailure:
            raise
        except Exception as exc:
            if not overwrite and _is_precondition_failed(exc):
                return False
            raise RuntimeFailure("source_request_failed") from exc
        finally:
            close = getattr(client, "close", None)
            if callable(close):
                close()


def create(config: GCSStorageConfig, secrets: SecretResolver) -> GCSObjectStore:
    def make_client() -> Any:
        storage, _ = _load_gcs()
        kwargs: dict[str, Any] = {}
        if config.project is not None:
            kwargs["project"] = config.project
        if isinstance(config.auth, GcsServiceAccountAuth):
            try:
                service_account = importlib.import_module("google.oauth2.service_account")
            except ImportError as exc:
                raise RuntimeFailure("component_unavailable") from exc
            try:
                info = json.loads(secrets.get(config.auth.credentials_json_env))
            except (ValueError, RecursionError) as exc:
                raise RuntimeFailure("invalid_source_config") from exc
            kwargs["credentials"] = service_account.Credentials.from_service_account_info(info)
        elif not isinstance(config.auth, DefaultCloudAuth):
            raise RuntimeFailure("invalid_source_config")
        return storage.Client(**kwargs)

    return GCSObjectStore(bucket=config.bucket, client_factory=make_client)
