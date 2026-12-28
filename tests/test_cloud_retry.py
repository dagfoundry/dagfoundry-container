"""Retries, races, and failed lookups on immutable stores, for every cloud backend."""

import hashlib
import io
import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

# Load this first: contracts and cloud_storage.contracts import each other.
import dagfoundry_container.contracts  # noqa: F401
from dagfoundry_container.cloud_storage.backends.azure import AzureBlobObjectStore
from dagfoundry_container.cloud_storage.backends.gcs import GCSObjectStore
from dagfoundry_container.cloud_storage.backends.s3 import S3ObjectStore
from dagfoundry_container.cloud_storage.dataset_store import ObjectDatasetStore
from dagfoundry_container.cloud_storage.ports import ObjectNotFound, ObjectStore
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Commit
from dagfoundry_container.reporting.ports import ReportArtifact
from dagfoundry_container.reporting.store import ObjectReportStore

KEY = "a" * 64
COMMIT = Commit(key=KEY, fingerprint="1" * 64)
OTHER = Commit(key=KEY, fingerprint="2" * 64)
DATASET = f"datasets/{KEY}/manifest.json"
REPORT = f"reports/{KEY}/manifest.json"


@dataclass
class Bucket:
    """Objects behind a fake SDK client. `fault` makes every read fail."""

    objects: dict[str, bytes] = field(default_factory=dict)
    fault: str | None = None


class FakeBody(io.BytesIO):
    def iter_chunks(self, chunk_size: int) -> Iterator[bytes]:
        while chunk := self.read(chunk_size):
            yield chunk


class FakeS3Client:
    def __init__(self, bucket: Bucket) -> None:
        self._bucket = bucket

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        fault = self._bucket.fault
        if fault == "network":
            raise EndpointConnectionError(endpoint_url="https://s3.invalid")
        if fault == "forbidden":
            raise self._error("AccessDenied", 403, "GetObject")
        if fault == "no_bucket":
            raise self._error("NoSuchBucket", 404, "GetObject")
        if Key not in self._bucket.objects:
            raise self._error("NoSuchKey", 404, "GetObject")
        return {"Body": FakeBody(self._bucket.objects[Key])}

    def put_object(self, *, Key: str, Body: bytes, **kwargs: Any) -> None:
        if kwargs.get("IfNoneMatch") == "*" and Key in self._bucket.objects:
            raise self._error("PreconditionFailed", 412, "PutObject")
        self._bucket.objects[Key] = Body

    def close(self) -> None:
        pass

    @staticmethod
    def _error(code: str, status: int, operation: str) -> ClientError:
        return ClientError(
            {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, operation
        )


class GoogleError(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(str(code))
        self.code = code


class FakeGCSClient:
    def __init__(self, bucket: Bucket) -> None:
        self._bucket = bucket

    def bucket(self, name: str) -> "FakeGCSClient":
        return self

    def blob(self, key: str, *, generation: int | None = None) -> "FakeGCSBlob":
        return FakeGCSBlob(self._bucket, key)


class FakeGCSBlob:
    def __init__(self, bucket: Bucket, key: str) -> None:
        self._bucket = bucket
        self._key = key

    def download_as_bytes(self) -> bytes:
        if self._bucket.fault == "network":
            raise ConnectionError("unreachable")
        if self._bucket.fault == "forbidden":
            raise GoogleError(403)
        if self._key not in self._bucket.objects:
            raise GoogleError(404)
        return self._bucket.objects[self._key]

    def open(self, mode: str) -> io.BytesIO:
        return io.BytesIO(self.download_as_bytes())

    def upload_from_string(
        self, data: bytes, *, content_type: str, if_generation_match: int | None = None
    ) -> None:
        if if_generation_match == 0 and self._key in self._bucket.objects:
            raise GoogleError(412)
        self._bucket.objects[self._key] = data


class AzureError(Exception):
    def __init__(self, status_code: int, error_code: str) -> None:
        super().__init__(error_code)
        self.status_code = status_code
        self.error_code = error_code


class FakeAzureContainer:
    def __init__(self, bucket: Bucket) -> None:
        self._bucket = bucket

    def get_blob_client(self, key: str) -> "FakeAzureBlob":
        return FakeAzureBlob(self._bucket, key)


class FakeAzureBlob:
    def __init__(self, bucket: Bucket, key: str) -> None:
        self._bucket = bucket
        self._key = key

    def download_blob(self) -> "FakeAzureDownload":
        if self._bucket.fault == "network":
            raise ConnectionError("unreachable")
        if self._bucket.fault == "forbidden":
            raise AzureError(403, "AuthorizationPermissionMismatch")
        if self._bucket.fault == "no_bucket":
            raise AzureError(404, "ContainerNotFound")
        if self._key not in self._bucket.objects:
            raise AzureError(404, "BlobNotFound")
        return FakeAzureDownload(self._bucket.objects[self._key])

    def upload_blob(self, data: bytes, *, overwrite: bool, **kwargs: Any) -> None:
        if not overwrite and self._key in self._bucket.objects:
            raise AzureError(409, "BlobAlreadyExists")
        self._bucket.objects[self._key] = data


class FakeAzureDownload:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def readall(self) -> bytes:
        return self._data

    def chunks(self) -> Iterator[bytes]:
        yield self._data


BACKENDS: dict[str, Callable[[Bucket], ObjectStore]] = {
    "s3": lambda bucket: S3ObjectStore("b", lambda: FakeS3Client(bucket)),
    "gcs": lambda bucket: GCSObjectStore("b", lambda: FakeGCSClient(bucket)),
    "azure": lambda bucket: AzureBlobObjectStore(lambda: FakeAzureContainer(bucket)),
}


@pytest.fixture
def bucket() -> Bucket:
    return Bucket()


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest, bucket: Bucket) -> ObjectStore:
    return BACKENDS[request.param](bucket)


class RacingStore:
    """Run another writer to completion just before this writer's first save."""

    def __init__(self, store: ObjectStore, other_writer: Callable[[], object]) -> None:
        self._store = store
        self._other_writer: Callable[[], object] | None = other_writer
        self.open = store.open
        self.get = store.get

    def save(self, key: str, data: bytes, **kwargs: Any) -> bool:
        if self._other_writer is not None:
            other_writer, self._other_writer = self._other_writer, None
            other_writer()
        return self._store.save(key, data, **kwargs)


def unread_rows() -> Iterator[dict[str, object]]:
    pytest.fail("the source must not be read")
    yield {}


def report(content: bytes) -> ReportArtifact:
    return ReportArtifact("r.csv", content, "text/csv", 1)


def store_legacy_dataset(bucket: Bucket, part: str) -> None:
    """Write a dataset the way versions before content-named parts did."""
    data = b'{"id":1}\n'
    manifest = {
        "version": 1,
        "key": KEY,
        "fingerprint": COMMIT.fingerprint,
        "columns": ["id"],
        "rows": 1,
        "sha256": hashlib.sha256(data).hexdigest(),
        "part": part,
    }
    bucket.objects[f"datasets/{KEY}/{part}"] = data
    bucket.objects[DATASET] = json.dumps(manifest).encode()


def test_get_distinguishes_missing_objects(backend):
    with pytest.raises(ObjectNotFound) as caught:
        backend.get("missing")
    assert caught.value.code == "source_request_failed"


@pytest.mark.parametrize(
    ("provider", "fault"),
    [
        *((provider, fault) for provider in BACKENDS for fault in ("network", "forbidden")),
        ("s3", "no_bucket"),
        ("azure", "no_bucket"),
    ],
)
def test_failed_lookup_is_not_treated_as_missing(provider, fault):
    bucket = Bucket(fault=fault)
    backend = BACKENDS[provider](bucket)
    with pytest.raises(RuntimeFailure, match="source_request_failed") as caught:
        backend.get("k")
    assert not isinstance(caught.value, ObjectNotFound)
    with pytest.raises(RuntimeFailure, match="source_request_failed"):
        ObjectDatasetStore(backend).publish(COMMIT, unread_rows())
    with pytest.raises(RuntimeFailure, match="source_request_failed"):
        ObjectReportStore(backend).publish_report(COMMIT, report(b"one"))
    assert bucket.objects == {}


def test_dataset_retry_reuses_first_result_without_reading_source(backend, bucket):
    store = ObjectDatasetStore(backend, prefix="env/prod")
    first = store.publish(COMMIT, [{"id": 1}])
    stored = dict(bucket.objects)

    retried = store.publish(COMMIT, unread_rows())
    assert (retried.manifest, retried.rows, retried.reused) == (first.manifest, 1, True)
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        store.publish(OTHER, unread_rows())

    assert bucket.objects == stored
    assert list(store.read(first.manifest)) == [{"id": 1}]


def test_dataset_retry_verifies_the_stored_part(backend, bucket):
    store = ObjectDatasetStore(backend)
    store.publish(COMMIT, [{"id": 1}])
    part = next(key for key in bucket.objects if "/parts/" in key)
    bucket.objects[part] = b'{"id":9}\n'
    with pytest.raises(RuntimeFailure, match="invalid_dataset"):
        store.publish(COMMIT, unread_rows())


@pytest.mark.parametrize("rows", [[{"id": 1}], [{"id": 2}]], ids=["same", "changed"])
def test_dataset_race_keeps_the_winner(backend, rows):
    winner = ObjectDatasetStore(backend)
    loser = ObjectDatasetStore(
        RacingStore(backend, lambda: winner.publish(COMMIT, [{"id": 1}])),
    )
    assert loser.publish(COMMIT, rows).reused is True
    assert list(winner.read(DATASET)) == [{"id": 1}]


def test_dataset_race_with_other_fingerprint_conflicts(backend):
    winner = ObjectDatasetStore(backend)
    loser = ObjectDatasetStore(
        RacingStore(backend, lambda: winner.publish(COMMIT, [{"id": 1}])),
    )
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        loser.publish(OTHER, [{"id": 2}])
    assert list(winner.read(DATASET)) == [{"id": 1}]


def test_dataset_retry_after_interrupted_publish(backend, bucket):
    store = ObjectDatasetStore(backend)
    store.publish(COMMIT, [{"id": 1}])
    del bucket.objects[DATASET]
    assert store.publish(COMMIT, [{"id": 1}]).reused is False
    assert list(store.read(DATASET)) == [{"id": 1}]


@pytest.mark.parametrize("part", [f"parts/{COMMIT.fingerprint}.jsonl", "records.jsonl"])
def test_stored_legacy_datasets_stay_readable(backend, bucket, part):
    store_legacy_dataset(bucket, part)
    store = ObjectDatasetStore(backend)
    assert store.publish(COMMIT, unread_rows()).reused is True
    assert list(store.read(DATASET)) == [{"id": 1}]


def test_report_retry_keeps_the_first_report(backend, bucket):
    store = ObjectReportStore(backend, prefix="env/prod")
    assert store.publish_report(COMMIT, report(b"one")).reused is False
    stored = dict(bucket.objects)

    assert store.publish_report(COMMIT, report(b"two")).reused is True
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        store.publish_report(OTHER, report(b"two"))

    assert bucket.objects == stored
    assert store.read_report(REPORT).content == b"one"


@pytest.mark.parametrize("content", [b"one", b"two"], ids=["same", "changed"])
def test_report_race_keeps_the_winner(backend, content):
    winner = ObjectReportStore(backend)
    loser = ObjectReportStore(
        RacingStore(backend, lambda: winner.publish_report(COMMIT, report(b"one"))),
    )
    assert loser.publish_report(COMMIT, report(content)).reused is True
    assert winner.read_report(REPORT).content == b"one"


def test_stored_legacy_reports_stay_readable(backend, bucket):
    part = f"{COMMIT.fingerprint}-r.csv"
    manifest = {
        "version": 1,
        "key": KEY,
        "fingerprint": COMMIT.fingerprint,
        "filename": "r.csv",
        "mime_type": "text/csv",
        "rows": 1,
        "bytes": 3,
        "sha256": hashlib.sha256(b"one").hexdigest(),
        "part": part,
    }
    bucket.objects[f"reports/{KEY}/{part}"] = b"one"
    bucket.objects[REPORT] = json.dumps(manifest).encode()
    store = ObjectReportStore(backend)
    assert store.publish_report(COMMIT, report(b"two")).reused is True
    assert store.read_report(REPORT).content == b"one"
