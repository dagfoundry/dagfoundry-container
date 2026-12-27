"""Immutable single-part datasets on a trusted, local filesystem."""

import hashlib
import json
import re
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from .errors import RuntimeFailure
from .ports import Commit, Dataset, Row

_HEX = r"[a-f0-9]{64}"
_REFERENCE = re.compile(rf"datasets/({_HEX})/manifest\.json")
_PART = "records.jsonl"


def _require(condition: bool) -> None:
    if not condition:
        raise RuntimeFailure("invalid_dataset")


def _local(path: Path) -> Path:
    """Reject redirecting paths below the configured root, including symlinked parents."""
    try:
        resolved = path.resolve()
    except (OSError, RuntimeError) as exc:
        raise RuntimeFailure("invalid_dataset") from exc
    _require(resolved == path)
    return path


@dataclass(frozen=True)
class _Manifest:
    version: int
    key: str
    fingerprint: str
    columns: list[str]
    rows: int
    sha256: str
    part: str


def _metadata(directory: Path) -> _Manifest:
    try:
        path = _local(directory / "manifest.json")
        meta = _Manifest(**json.loads(path.read_bytes()))
        _require(type(meta.version) is int and meta.version == 1 and meta.part == _PART)
        _require(meta.key == directory.name and type(meta.rows) is int and meta.rows >= 0)
        _require(re.fullmatch(_HEX, meta.fingerprint) is not None)
        _require(re.fullmatch(_HEX, meta.sha256) is not None)
        _require(isinstance(meta.columns, list) and (meta.rows > 0 or not meta.columns))
        return meta
    except (OSError, TypeError, ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_dataset") from exc


def _stage(directory: Path, commit: Commit, rows: Iterable[Row]) -> _Manifest:
    digest = hashlib.sha256()
    columns: list[str] = []
    count = 0
    with (directory / _PART).open("xb") as part:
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
            part.write(line)
            digest.update(line)
            count += 1
    meta = _Manifest(1, commit.key, commit.fingerprint, columns, count, digest.hexdigest(), _PART)
    (directory / "manifest.json").write_text(json.dumps(asdict(meta)), encoding="utf-8")
    return meta


def _stream(directory: Path, meta: _Manifest) -> Iterator[Row]:
    digest = hashlib.sha256()
    count = 0
    try:
        with _local(directory / _PART).open("rb") as part:
            for line in part:
                digest.update(line)
                row = json.loads(line)
                _require(isinstance(row, dict) and sorted(row) == meta.columns)
                count += 1
                yield row
    except (OSError, ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_dataset") from exc
    _require(count == meta.rows and digest.hexdigest() == meta.sha256)


class LocalDatasetStore:
    def __init__(self, root: Path) -> None:
        self._base = root.resolve() / "datasets"

    def publish(self, commit: Commit, rows: Iterable[Row]) -> Dataset:
        _require(re.fullmatch(_HEX, commit.key) is not None)
        _require(re.fullmatch(_HEX, commit.fingerprint) is not None)
        # Create the shared parent before resolving it. On Windows, resolving
        # a missing path while another process creates its parent can race.
        self._base.mkdir(parents=True, exist_ok=True)
        directory = _local(self._base) / commit.key
        _require(not directory.is_symlink())
        reference = f"datasets/{commit.key}/manifest.json"
        if not directory.exists():
            with TemporaryDirectory(dir=self._base, prefix=".pending-") as temp:
                staged = Path(temp) / "dataset"
                staged.mkdir()
                meta = _stage(staged, commit, rows)
                try:
                    # The winner publishes a nonempty directory. A second rename cannot
                    # replace it, even when both writers passed the existence check.
                    staged.rename(directory)
                except OSError:
                    if not directory.exists():
                        raise
                else:
                    return Dataset(reference, meta.rows)

        existing = _metadata(_local(directory))
        if existing.fingerprint != commit.fingerprint:
            raise RuntimeFailure("commit_conflict")
        for _ in _stream(directory, existing):
            pass
        return Dataset(reference, existing.rows, reused=True)

    def read(self, manifest: str) -> Iterator[Row]:
        """Exhaust the iterator before committing writes to verify the complete checksum."""
        match = _REFERENCE.fullmatch(manifest)
        if not match:
            raise RuntimeFailure("invalid_dataset")
        directory = self._base / match[1]
        yield from _stream(directory, _metadata(directory))
