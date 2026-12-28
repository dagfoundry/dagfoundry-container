"""Immutable dataset store backed by any ObjectStore (S3, GCS, Azure Blob, etc.)."""

import hashlib
import json
import re
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass

from ..errors import RuntimeFailure
from ..ports import Commit, Dataset, Row
from .ports import ObjectNotFound, ObjectStore

_HEX = r"[a-f0-9]{64}"
_REFERENCE = re.compile(rf"datasets/({_HEX})/manifest\.json")
_SAFE_PART = re.compile(rf"(?:records\.jsonl|parts/{_HEX}\.jsonl)")


def _require(condition: bool) -> None:
    if not condition:
        raise RuntimeFailure("invalid_dataset")


@dataclass(frozen=True)
class _Manifest:
    version: int
    key: str
    fingerprint: str
    columns: list[str]
    rows: int
    sha256: str
    part: str


def _parse_manifest(raw: bytes, expected_key: str) -> _Manifest:
    try:
        meta = _Manifest(**json.loads(raw))
        _require(type(meta.version) is int and meta.version == 1)
        _require(re.fullmatch(_SAFE_PART, meta.part) is not None)
        _require(meta.key == expected_key and type(meta.rows) is int and meta.rows >= 0)
        _require(re.fullmatch(_HEX, meta.fingerprint) is not None)
        _require(re.fullmatch(_HEX, meta.sha256) is not None)
        _require(isinstance(meta.columns, list) and (meta.rows > 0 or not meta.columns))
        return meta
    except (TypeError, ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_dataset") from exc


def _serialize_rows(commit: Commit, rows: Iterable[Row]) -> tuple[bytes, _Manifest]:
    digest = hashlib.sha256()
    buffer = bytearray()
    columns: list[str] = []
    count = 0
    for row in rows:
        _require(isinstance(row, dict) and all(isinstance(k, str) for k in row))
        if count == 0:
            columns = sorted(row)
        else:
            _require(sorted(row) == columns)
        try:
            line = (json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n").encode()
        except (TypeError, ValueError, RecursionError) as exc:
            raise RuntimeFailure("invalid_dataset") from exc
        buffer.extend(line)
        digest.update(line)
        count += 1
    sha256 = digest.hexdigest()
    # Name the part by its content, so different rows can never replace a published part.
    part = f"parts/{sha256}.jsonl"
    meta = _Manifest(1, commit.key, commit.fingerprint, columns, count, sha256, part)
    return bytes(buffer), meta


def _iter_lines(chunks: Iterator[bytes]) -> Iterator[bytes]:
    pending = bytearray()
    for chunk in chunks:
        if not chunk:
            continue
        start = 0
        while True:
            newline = chunk.find(b"\n", start)
            if newline == -1:
                pending.extend(chunk[start:])
                break
            pending.extend(chunk[start : newline + 1])
            yield bytes(pending)
            pending.clear()
            start = newline + 1
    if pending:
        yield bytes(pending)


class ObjectDatasetStore:
    """Publish and verify immutable datasets on any ObjectStore."""

    def __init__(self, store: ObjectStore, *, prefix: str = "") -> None:
        self._store = store
        self._prefix = prefix.strip("/")

    def _key(self, relative: str) -> str:
        return f"{self._prefix}/{relative}" if self._prefix else relative

    def _read_manifest(self, commit_key: str) -> _Manifest:
        try:
            raw = self._store.get(self._key(f"datasets/{commit_key}/manifest.json"))
        except RuntimeFailure as exc:
            raise RuntimeFailure("invalid_dataset") from exc
        return _parse_manifest(raw, commit_key)

    def _find_manifest(self, commit_key: str) -> _Manifest | None:
        """Return None only if the manifest is confirmed missing. Other errors propagate."""
        try:
            raw = self._store.get(self._key(f"datasets/{commit_key}/manifest.json"))
        except ObjectNotFound:
            return None
        return _parse_manifest(raw, commit_key)

    def _stream_part(self, commit_key: str, meta: _Manifest) -> Iterator[Row]:
        digest = hashlib.sha256()
        count = 0
        part_key = self._key(f"datasets/{commit_key}/{meta.part}")
        try:
            with self._store.open(part_key) as chunks:
                for line in _iter_lines(chunks):
                    digest.update(line)
                    row = json.loads(line)
                    _require(isinstance(row, dict) and sorted(row) == meta.columns)
                    count += 1
                    yield row
        except RuntimeFailure:
            raise
        except (ValueError, RecursionError) as exc:
            raise RuntimeFailure("invalid_dataset") from exc
        _require(count == meta.rows and digest.hexdigest() == meta.sha256)

    def _verify_part(self, commit_key: str, meta: _Manifest) -> None:
        for _ in self._stream_part(commit_key, meta):
            pass

    def _reuse(self, commit: Commit, reference: str, existing: _Manifest) -> Dataset:
        if existing.fingerprint != commit.fingerprint:
            raise RuntimeFailure("commit_conflict")
        self._verify_part(commit.key, existing)
        return Dataset(reference, existing.rows, reused=True)

    def publish(self, commit: Commit, rows: Iterable[Row]) -> Dataset:
        _require(re.fullmatch(_HEX, commit.key) is not None)
        _require(re.fullmatch(_HEX, commit.fingerprint) is not None)
        reference = f"datasets/{commit.key}/manifest.json"
        existing = self._find_manifest(commit.key)
        if existing is not None:
            return self._reuse(commit, reference, existing)

        payload, meta = _serialize_rows(commit, rows)
        saved = self._store.save(
            self._key(f"datasets/{commit.key}/{meta.part}"),
            payload,
            content_type="application/x-ndjson",
            overwrite=False,
        )
        if not saved:
            # An interrupted attempt or a concurrent writer stored the same content.
            self._verify_part(commit.key, meta)
        manifest_bytes = json.dumps(asdict(meta), separators=(",", ":")).encode("utf-8")
        created = self._store.save(
            self._key(reference),
            manifest_bytes,
            content_type="application/json",
            overwrite=False,
        )
        if created:
            return Dataset(reference, meta.rows)

        # Another writer published first.
        return self._reuse(commit, reference, self._read_manifest(commit.key))

    def read(self, manifest: str) -> Iterator[Row]:
        """Exhaust the iterator before committing writes to verify the complete checksum."""
        match = _REFERENCE.fullmatch(manifest)
        if not match:
            raise RuntimeFailure("invalid_dataset")
        commit_key = match[1]
        yield from self._stream_part(commit_key, self._read_manifest(commit_key))
