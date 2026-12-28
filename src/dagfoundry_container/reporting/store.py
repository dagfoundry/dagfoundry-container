"""Atomic report artifact storage (local and cloud ObjectStore) with integrity checks."""

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Protocol

from ..cloud_storage.ports import ObjectNotFound, ObjectStore
from ..errors import RuntimeFailure
from ..ports import Commit, Receipt
from .ports import ReportArtifact

_HEX = r"[a-f0-9]{64}"
_REFERENCE = re.compile(rf"reports/({_HEX})/manifest\.json")


def _require(condition: bool) -> None:
    if not condition:
        raise RuntimeFailure("invalid_dataset")


@dataclass(frozen=True)
class _ReportManifest:
    key: str
    fingerprint: str
    filename: str
    mime_type: str
    rows: int
    sha256: str
    part: str


def _manifest_dict(commit: Commit, artifact: ReportArtifact, part: str) -> dict[str, object]:
    return {
        "version": 1,
        "key": commit.key,
        "fingerprint": commit.fingerprint,
        "filename": artifact.filename,
        "mime_type": artifact.mime_type,
        "rows": artifact.rows,
        "bytes": len(artifact.content),
        "sha256": hashlib.sha256(artifact.content).hexdigest(),
        "part": part,
    }


def _parse_manifest(raw: bytes, expected_key: str) -> _ReportManifest:
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_dataset") from exc
    _require(isinstance(data, dict))
    _require(data.get("version") == 1 and data.get("key") == expected_key)
    fingerprint = data.get("fingerprint")
    filename = data.get("filename")
    mime_type = data.get("mime_type")
    rows = data.get("rows")
    sha256 = data.get("sha256")
    part = data.get("part") or filename
    _require(isinstance(fingerprint, str) and bool(fingerprint))
    _require(isinstance(filename, str) and bool(filename))
    _require(isinstance(mime_type, str) and bool(mime_type))
    _require(type(rows) is int and rows >= 0)
    _require(isinstance(sha256, str) and bool(sha256))
    _require(isinstance(part, str) and bool(part))
    assert (
        isinstance(fingerprint, str)
        and isinstance(filename, str)
        and isinstance(mime_type, str)
        and isinstance(rows, int)
        and isinstance(sha256, str)
        and isinstance(part, str)
    )
    return _ReportManifest(expected_key, fingerprint, filename, mime_type, rows, sha256, part)


class ReportStore(Protocol):
    """Persist and retrieve rendered ReportArtifacts with SHA-256 verification."""

    def publish_report(self, commit: Commit, artifact: ReportArtifact) -> Receipt: ...

    def read_report(self, manifest: str) -> ReportArtifact: ...


class LocalReportStore:
    def __init__(self, root: Path) -> None:
        self._base = root.resolve() / "reports"

    def publish_report(self, commit: Commit, artifact: ReportArtifact) -> Receipt:
        _require(re.fullmatch(_HEX, commit.key) is not None)
        _require(re.fullmatch(_HEX, commit.fingerprint) is not None)
        self._base.mkdir(parents=True, exist_ok=True)
        directory = self._base / commit.key
        if not directory.exists():
            meta = _manifest_dict(commit, artifact, artifact.filename)
            with TemporaryDirectory(dir=self._base, prefix=".pending-") as temp:
                staged = Path(temp) / "report"
                staged.mkdir()
                (staged / artifact.filename).write_bytes(artifact.content)
                (staged / "manifest.json").write_text(json.dumps(meta), encoding="utf-8")
                try:
                    staged.rename(directory)
                except OSError:
                    if not directory.exists():
                        raise
                else:
                    return Receipt(key=commit.key, rows=artifact.rows)

        try:
            existing = _parse_manifest((directory / "manifest.json").read_bytes(), commit.key)
        except OSError as exc:
            raise RuntimeFailure("invalid_dataset") from exc
        if existing.fingerprint != commit.fingerprint:
            raise RuntimeFailure("commit_conflict")
        return Receipt(key=commit.key, rows=existing.rows, reused=True)

    def read_report(self, manifest: str) -> ReportArtifact:
        match = _REFERENCE.fullmatch(manifest)
        if not match:
            raise RuntimeFailure("invalid_dataset")
        directory = self._base / match[1]
        try:
            meta = _parse_manifest((directory / "manifest.json").read_bytes(), match[1])
            content = (directory / meta.part).read_bytes()
        except OSError as exc:
            raise RuntimeFailure("invalid_dataset") from exc
        _require(hashlib.sha256(content).hexdigest() == meta.sha256)
        return ReportArtifact(
            filename=meta.filename,
            content=content,
            mime_type=meta.mime_type,
            rows=meta.rows,
        )


class ObjectReportStore:
    """Publish and verify ReportArtifacts on any cloud ObjectStore."""

    def __init__(self, store: ObjectStore, *, prefix: str = "") -> None:
        self._store = store
        self._prefix = prefix.strip("/")

    def _key(self, relative: str) -> str:
        return f"{self._prefix}/{relative}" if self._prefix else relative

    def _find_manifest(self, key: str) -> _ReportManifest | None:
        """Return None only if the manifest is confirmed missing. Other errors propagate."""
        try:
            raw = self._store.get(self._key(f"reports/{key}/manifest.json"))
        except ObjectNotFound:
            return None
        return _parse_manifest(raw, key)

    def _read_part(self, key: str, part: str, sha256: str) -> bytes:
        content = self._store.get(self._key(f"reports/{key}/{part}"))
        _require(hashlib.sha256(content).hexdigest() == sha256)
        return content

    def _reuse(self, commit: Commit, existing: _ReportManifest) -> Receipt:
        if existing.fingerprint != commit.fingerprint:
            raise RuntimeFailure("commit_conflict")
        self._read_part(commit.key, existing.part, existing.sha256)
        return Receipt(key=commit.key, rows=existing.rows, reused=True)

    def publish_report(self, commit: Commit, artifact: ReportArtifact) -> Receipt:
        _require(re.fullmatch(_HEX, commit.key) is not None)
        _require(re.fullmatch(_HEX, commit.fingerprint) is not None)
        existing = self._find_manifest(commit.key)
        if existing is not None:
            return self._reuse(commit, existing)

        # Name the part by its content, so another rendering can never replace a published part.
        sha256 = hashlib.sha256(artifact.content).hexdigest()
        part = f"{sha256}-{artifact.filename}"
        meta = _manifest_dict(commit, artifact, part)
        saved = self._store.save(
            self._key(f"reports/{commit.key}/{part}"),
            artifact.content,
            content_type=artifact.mime_type,
            overwrite=False,
        )
        if not saved:
            # An interrupted attempt or a concurrent writer stored the same content.
            self._read_part(commit.key, part, sha256)
        manifest_bytes = json.dumps(meta, separators=(",", ":")).encode("utf-8")
        created = self._store.save(
            self._key(f"reports/{commit.key}/manifest.json"),
            manifest_bytes,
            content_type="application/json",
            overwrite=False,
        )
        if created:
            return Receipt(key=commit.key, rows=artifact.rows)

        # Another writer published first.
        existing = self._find_manifest(commit.key)
        if existing is None:
            raise RuntimeFailure("invalid_dataset")
        return self._reuse(commit, existing)

    def read_report(self, manifest: str) -> ReportArtifact:
        match = _REFERENCE.fullmatch(manifest)
        if not match:
            raise RuntimeFailure("invalid_dataset")
        key = match[1]
        try:
            raw = self._store.get(self._key(f"reports/{key}/manifest.json"))
            meta = _parse_manifest(raw, key)
            content = self._read_part(key, meta.part, meta.sha256)
        except RuntimeFailure as exc:
            raise RuntimeFailure("invalid_dataset") from exc
        return ReportArtifact(
            filename=meta.filename,
            content=content,
            mime_type=meta.mime_type,
            rows=meta.rows,
        )
