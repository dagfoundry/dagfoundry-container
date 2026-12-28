"""Tests for extensible cloud ObjectStore backends, ObjectDatasetStore, and cloud extractors."""

import io
import json
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from botocore.stub import Stubber

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.cloud_storage.backends.azure import AzureBlobObjectStore
from dagfoundry_container.cloud_storage.backends.gcs import GCSObjectStore
from dagfoundry_container.cloud_storage.backends.s3 import S3ObjectStore
from dagfoundry_container.cloud_storage.backends.s3 import create as create_s3
from dagfoundry_container.cloud_storage.contracts import (
    AwsStaticKeyAuth,
    AzureBlobStorageConfig,
    GCSStorageConfig,
    S3StorageConfig,
)
from dagfoundry_container.cloud_storage.dataset_store import ObjectDatasetStore
from dagfoundry_container.cloud_storage.ports import ObjectNotFound
from dagfoundry_container.cloud_storage.registry import DefaultObjectStoreFactory
from dagfoundry_container.contracts import Empty
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.extractors.contracts import (
    AzureBlobSettings,
    GCSSettings,
    S3Settings,
)
from dagfoundry_container.extractors.object_storage import ObjectStorageExtractor
from dagfoundry_container.extractors.secrets import EnvSecretResolver
from dagfoundry_container.ports import Commit
from dagfoundry_container.storage import LocalDatasetStore


class MemoryObjectStore:
    """In-memory ObjectStore test double implementing atomic put_if_absent."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    @contextmanager
    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> Generator[Iterator[bytes], None, None]:
        _ = version_id
        if key not in self.objects:
            raise RuntimeFailure("source_request_failed")
        data = self.objects[key]

        def chunks() -> Iterator[bytes]:
            for i in range(0, len(data), chunk_size):
                yield data[i : i + chunk_size]

        yield chunks()

    def get(self, key: str, *, version_id: str | None = None) -> bytes:
        _ = version_id
        if key not in self.objects:
            raise ObjectNotFound()
        return self.objects[key]

    def save(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = True,
    ) -> bool:
        _ = content_type
        if not overwrite and key in self.objects:
            return False
        self.objects[key] = data
        return True


def test_object_dataset_store_publish_replay_conflict_and_integrity():
    backend = MemoryObjectStore()
    store = ObjectDatasetStore(backend, prefix="staging/env-a")
    commit = Commit(key="a" * 64, fingerprint="1" * 64)
    rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

    published = store.publish(commit, rows)
    assert published.manifest == f"datasets/{'a' * 64}/manifest.json"
    assert published.rows == 2
    assert published.reused is False
    assert list(store.read(published.manifest)) == rows

    # Idempotent replay returns reused=True
    replayed = store.publish(commit, rows)
    assert replayed.manifest == published.manifest
    assert replayed.rows == 2
    assert replayed.reused is True

    # Conflicting fingerprint on same key fails without corrupting the committed dataset
    conflict = Commit(key="a" * 64, fingerprint="2" * 64)
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        store.publish(conflict, [{"id": 9, "name": "Other"}])
    assert list(store.read(published.manifest)) == rows

    # Tampering with stored part triggers invalid_dataset on read
    part_key = next(key for key in backend.objects if "/parts/" in key)
    backend.objects[part_key] = backend.objects[part_key].replace(b"Alice", b"Mallory")
    with pytest.raises(RuntimeFailure, match="invalid_dataset"):
        list(store.read(published.manifest))


def test_object_dataset_store_empty_dataset_and_bad_reference():
    store = ObjectDatasetStore(MemoryObjectStore())
    commit = Commit(key="b" * 64, fingerprint="3" * 64)
    dataset = store.publish(commit, [])
    assert dataset.rows == 0
    assert list(store.read(dataset.manifest)) == []

    with pytest.raises(RuntimeFailure, match="invalid_dataset"):
        list(store.read("datasets/not-hex/manifest.json"))


def test_s3_object_store_operations_and_static_auth(monkeypatch):
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="k", aws_secret_access_key="s"
    )
    stub = Stubber(client)
    stub.add_response(
        "put_object",
        {},
        {
            "Bucket": "my-bucket",
            "Key": "k.json",
            "Body": b"hello",
            "ContentType": "application/json",
            "IfNoneMatch": "*",
        },
    )
    stub.add_client_error(
        "put_object",
        service_error_code="PreconditionFailed",
        http_status_code=412,
        expected_params={
            "Bucket": "my-bucket",
            "Key": "k.json",
            "Body": b"hello",
            "ContentType": "application/json",
            "IfNoneMatch": "*",
        },
    )
    stub.add_response(
        "get_object",
        {"Body": StreamingBody(io.BytesIO(b"hello"), 5)},
        {"Bucket": "my-bucket", "Key": "k.json"},
    )

    store = S3ObjectStore(bucket="my-bucket", client_factory=lambda: client)
    with stub:
        assert (
            store.save("k.json", b"hello", content_type="application/json", overwrite=False) is True
        )
        assert (
            store.save("k.json", b"hello", content_type="application/json", overwrite=False)
            is False
        )
        assert store.get("k.json") == b"hello"
    stub.assert_no_pending_responses()

    # Verify static key auth + endpoint_url wiring in create()
    monkeypatch.setenv("AWS_ID", "AKIAEXAMPLE")
    monkeypatch.setenv("AWS_SECRET", "SECRETKEY")
    monkeypatch.setenv("AWS_SESSION", "TOK")
    captured = {}

    def fake_boto3_client(service, **kwargs):
        captured["service"] = service
        captured["kwargs"] = kwargs
        return client

    cfg = S3StorageConfig(
        bucket="my-bucket",
        region="eu-west-1",
        endpoint_url="https://s3.custom.invalid",
        auth=AwsStaticKeyAuth(
            access_key_id_env="AWS_ID",
            secret_access_key_env="AWS_SECRET",
            session_token_env="AWS_SESSION",
        ),
    )
    s3_store = create_s3(cfg, EnvSecretResolver())
    with patch("dagfoundry_container.cloud_storage.backends.s3.boto3.client", fake_boto3_client):
        s3_store.client_factory()
    assert captured["service"] == "s3"
    assert captured["kwargs"] == {
        "region_name": "eu-west-1",
        "endpoint_url": "https://s3.custom.invalid/",
        "aws_access_key_id": "AKIAEXAMPLE",
        "aws_secret_access_key": "SECRETKEY",
        "aws_session_token": "TOK",
    }


def test_gcs_object_store_with_fake_client():
    class PreconditionFailed(Exception):
        code = 412

    class FakeBlob:
        def __init__(self, store: dict[str, bytes], key: str, generation: int | None) -> None:
            self._store = store
            self._key = key
            self.generation = generation

        def open(self, mode: str) -> io.BytesIO:
            assert mode == "rb"
            return io.BytesIO(self._store[self._key])

        def download_as_bytes(self) -> bytes:
            return self._store[self._key]

        def upload_from_string(
            self,
            data: bytes,
            *,
            content_type: str = "",
            if_generation_match: int | None = None,
        ) -> None:
            _ = content_type
            if if_generation_match == 0 and self._key in self._store:
                raise PreconditionFailed("exists")
            self._store[self._key] = data

    class FakeBucket:
        def __init__(self, store: dict[str, bytes]) -> None:
            self._store = store
            self.last_generation: int | None = None

        def blob(self, key: str, *, generation: int | None = None) -> FakeBlob:
            self.last_generation = generation
            return FakeBlob(self._store, key, generation)

    class FakeClient:
        def __init__(self, bucket: FakeBucket) -> None:
            self._bucket = bucket
            self.closed = False

        def bucket(self, name: str) -> FakeBucket:
            assert name == "gcs-bucket"
            return self._bucket

        def close(self) -> None:
            self.closed = True

    backing: dict[str, bytes] = {}
    bucket = FakeBucket(backing)
    store = GCSObjectStore(bucket="gcs-bucket", client_factory=lambda: FakeClient(bucket))

    assert store.save("items.jsonl", b'{"id":1}\n{"id":2}\n', overwrite=False) is True
    assert store.save("items.jsonl", b"overwrite", overwrite=False) is False
    assert store.get("items.jsonl", version_id="42") == b'{"id":1}\n{"id":2}\n'
    assert bucket.last_generation == 42

    with store.open("items.jsonl", chunk_size=4) as chunks:
        assert b"".join(chunks) == b'{"id":1}\n{"id":2}\n'

    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        store.get("items.jsonl", version_id="not-a-generation")


def test_azure_blob_object_store_with_fake_client():
    class ResourceExistsError(Exception):
        status_code = 409

    class FakeDownloader:
        def __init__(self, data: bytes) -> None:
            self._data = data

        def chunks(self) -> Iterator[bytes]:
            yield self._data[:5]
            yield self._data[5:]

        def readall(self) -> bytes:
            return self._data

    class FakeBlobClient:
        def __init__(self, store: dict[str, bytes], key: str) -> None:
            self._store = store
            self._key = key

        def download_blob(self, *, version_id: str | None = None) -> FakeDownloader:
            _ = version_id
            return FakeDownloader(self._store[self._key])

        def upload_blob(self, data: bytes, *, overwrite: bool, **kwargs) -> None:
            _ = kwargs
            if not overwrite and self._key in self._store:
                raise ResourceExistsError("exists")
            self._store[self._key] = data

    class FakeContainerClient:
        def __init__(self, store: dict[str, bytes]) -> None:
            self._store = store

        def get_blob_client(self, key: str) -> FakeBlobClient:
            return FakeBlobClient(self._store, key)

        def close(self) -> None:
            pass

    backing: dict[str, bytes] = {}
    store = AzureBlobObjectStore(container_client_factory=lambda: FakeContainerClient(backing))

    assert store.save("events.jsonl", b'{"a":1}\n{"a":2}\n', overwrite=False) is True
    assert store.save("events.jsonl", b"dup", overwrite=False) is False
    assert store.get("events.jsonl", version_id="2026-01-01") == b'{"a":1}\n{"a":2}\n'
    with store.open("events.jsonl") as chunks:
        assert b"".join(chunks) == b'{"a":1}\n{"a":2}\n'


def test_optional_cloud_sdk_missing_reports_component_unavailable():
    factory = DefaultObjectStoreFactory()
    secrets = EnvSecretResolver()

    gcs = factory.create(GCSStorageConfig(bucket="b"), secrets)
    with (
        patch(
            "dagfoundry_container.cloud_storage.backends.gcs.importlib.import_module",
            side_effect=ImportError("no gcs"),
        ),
        pytest.raises(RuntimeFailure, match="component_unavailable"),
    ):
        gcs.get("obj")

    azure = factory.create(
        AzureBlobStorageConfig(
            account_url="https://acct.blob.core.windows.net",
            container="raw",
        ),
        secrets,
    )
    with (
        patch(
            "dagfoundry_container.cloud_storage.backends.azure.importlib.import_module",
            side_effect=ImportError("no azure"),
        ),
        pytest.raises(RuntimeFailure, match="component_unavailable"),
    ):
        azure.get("obj")


def test_catalog_and_cli_support_gcs_and_azure_extractors(tmp_path, monkeypatch):
    ops = catalog()["operations"]
    assert isinstance(ops, dict)
    assert {"s3.extract@1", "gcs.extract@1", "azure_blob.extract@1"}.issubset(ops)

    memory = MemoryObjectStore()
    memory.save("events.jsonl", b'{"id":1}\n{"id":2}\n')

    def fake_create(_self, _config, _secrets):
        return memory

    sources = tmp_path / "sources.json"
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(sources))
    request_template = json.loads(
        (Path(__file__).parents[1] / "examples" / "extract.json").read_text()
    )

    for idx, (op, cfg) in enumerate(
        [
            ("gcs.extract@1", {"operation": "gcs.extract@1", "bucket": "b", "key": "events.jsonl"}),
            (
                "azure_blob.extract@1",
                {
                    "operation": "azure_blob.extract@1",
                    "account_url": "https://acct.blob.core.windows.net",
                    "container": "raw",
                    "blob": "events.jsonl",
                },
            ),
        ]
    ):
        sources.write_text(json.dumps({"src": cfg}))
        req = json.loads(json.dumps(request_template))
        req["operation"] = op
        req["arguments"] = {}
        req["bindings"]["source"] = "src"
        req["context"]["task_id"] = f"task-{idx}"
        with patch.object(DefaultObjectStoreFactory, "create", fake_create):
            line = execute(json.dumps(req), tmp_path)
        result = json.loads(line.removeprefix("DF_RESULT "))
        rows = list(LocalDatasetStore(tmp_path).read(result["outputs"]["records"]["manifest"]))
        assert rows == [{"id": 1}, {"id": 2}]


def test_object_storage_extractor_extensible_to_custom_provider():
    memory = MemoryObjectStore()
    memory.save("data.jsonl", b'{"k":"v"}\n')

    class CustomFactory:
        def create(self, config, secrets):
            _ = (config, secrets)
            return memory

    for settings in (
        S3Settings(bucket="b", key="data.jsonl"),
        GCSSettings(bucket="b", key="data.jsonl"),
        AzureBlobSettings(
            account_url="https://acct.blob.core.windows.net",
            container="c",
            blob="data.jsonl",
        ),
    ):
        extractor = ObjectStorageExtractor(
            settings=settings,
            arguments=Empty(),
            stores=CustomFactory(),
        )
        assert list(extractor.extract()) == [{"k": "v"}]


def test_s3_client_error_non_precondition_maps_to_source_request_failed():
    class FailingClient:
        def put_object(self, **kwargs):
            _ = kwargs
            raise ClientError(
                {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
                "PutObject",
            )

        def close(self):
            pass

    store = S3ObjectStore(bucket="b", client_factory=FailingClient)
    with pytest.raises(RuntimeFailure, match="source_request_failed"):
        store.save("k", b"data", overwrite=False)
