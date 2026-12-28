"""Amazon S3 (and S3-compatible) ObjectStore backend."""

from collections.abc import Callable, Generator, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Any

import boto3  # type: ignore[import-untyped]
from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import-untyped]

from ...errors import RuntimeFailure
from ...extractors.secrets import SecretResolver
from ..contracts import AwsStaticKeyAuth, DefaultCloudAuth, S3StorageConfig
from ..ports import ObjectNotFound

S3ClientFactory = Callable[[], Any]


def _is_precondition_failed(exc: ClientError) -> bool:
    response = getattr(exc, "response", {})
    code = response.get("Error", {}).get("Code")
    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return code in ("PreconditionFailed", "ConditionalRequestConflict") or status in (409, 412)


def _is_not_found(exc: Exception) -> bool:
    # A missing bucket is also a 404, so compare the code and not the status.
    response = getattr(exc, "response", {})
    return bool(response.get("Error", {}).get("Code") == "NoSuchKey")


@dataclass(frozen=True)
class S3ObjectStore:
    bucket: str
    client_factory: S3ClientFactory

    @contextmanager
    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> Generator[Iterator[bytes], None, None]:
        params: dict[str, Any] = {"Bucket": self.bucket, "Key": key}
        if version_id is not None:
            params["VersionId"] = version_id
        try:
            with (
                closing(self.client_factory()) as client,
                closing(client.get_object(**params)["Body"]) as body,
            ):
                yield body.iter_chunks(chunk_size=chunk_size)
        except (BotoCoreError, ClientError) as exc:
            raise RuntimeFailure("source_request_failed") from exc

    def get(self, key: str, *, version_id: str | None = None) -> bytes:
        params: dict[str, Any] = {"Bucket": self.bucket, "Key": key}
        if version_id is not None:
            params["VersionId"] = version_id
        try:
            with (
                closing(self.client_factory()) as client,
                closing(client.get_object(**params)["Body"]) as body,
            ):
                data: bytes = body.read()
                return data
        except (BotoCoreError, ClientError) as exc:
            if _is_not_found(exc):
                raise ObjectNotFound() from exc
            raise RuntimeFailure("source_request_failed") from exc

    def save(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = True,
    ) -> bool:
        params: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": key,
            "Body": data,
            "ContentType": content_type,
        }
        if not overwrite:
            params["IfNoneMatch"] = "*"
        try:
            with closing(self.client_factory()) as client:
                client.put_object(**params)
            return True
        except ClientError as exc:
            if not overwrite and _is_precondition_failed(exc):
                return False
            raise RuntimeFailure("source_request_failed") from exc
        except BotoCoreError as exc:
            raise RuntimeFailure("source_request_failed") from exc


def create(config: S3StorageConfig, secrets: SecretResolver) -> S3ObjectStore:
    def make_client() -> Any:
        kwargs: dict[str, Any] = {"region_name": config.region}
        if config.endpoint_url is not None:
            kwargs["endpoint_url"] = str(config.endpoint_url)
        if isinstance(config.auth, AwsStaticKeyAuth):
            kwargs["aws_access_key_id"] = secrets.get(config.auth.access_key_id_env)
            kwargs["aws_secret_access_key"] = secrets.get(config.auth.secret_access_key_env)
            if config.auth.session_token_env is not None:
                kwargs["aws_session_token"] = secrets.get(config.auth.session_token_env)
        elif not isinstance(config.auth, DefaultCloudAuth):
            raise RuntimeFailure("invalid_source_config")
        return boto3.client("s3", **kwargs)

    return S3ObjectStore(bucket=config.bucket, client_factory=make_client)
