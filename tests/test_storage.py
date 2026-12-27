import json
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Commit, Dataset, Row
from dagfoundry_container.storage import LocalDatasetStore

COMMIT = Commit("a" * 64, "b" * 64)
MANIFEST = f"datasets/{COMMIT.key}/manifest.json"


def test_single_pass_and_replay(tmp_path: Path) -> None:
    def rows() -> Iterator[Row]:
        yield {"id": 1, "name": "Renée"}
        yield {"name": None, "id": 2}

    def must_not_reopen() -> Iterator[Row]:
        raise AssertionError("replay consumed the source")
        yield

    original = LocalDatasetStore(tmp_path).publish(COMMIT, rows())
    assert original == Dataset(MANIFEST, 2)
    other = LocalDatasetStore(tmp_path)
    assert list(other.read(MANIFEST)) == list(rows())
    assert other.publish(COMMIT, must_not_reopen()) == Dataset(MANIFEST, 2, reused=True)
    with pytest.raises(RuntimeFailure) as failure:
        other.publish(Commit(COMMIT.key, "c" * 64), [])
    assert failure.value.code == "commit_conflict"
    assert list(other.read(MANIFEST)) == list(rows())


def test_empty_dataset(tmp_path: Path) -> None:
    store = LocalDatasetStore(tmp_path)
    assert store.publish(COMMIT, []) == Dataset(MANIFEST, 0)
    assert list(store.read(MANIFEST)) == []


def test_interruption_leaves_no_visible_data(tmp_path: Path) -> None:
    def interrupted() -> Iterator[Row]:
        yield {"id": 1}
        assert not (tmp_path / MANIFEST).exists()
        raise OSError("source stopped")

    store = LocalDatasetStore(tmp_path)
    with pytest.raises(OSError, match="source stopped"):
        store.publish(COMMIT, interrupted())
    assert not list((tmp_path / "datasets").iterdir())
    assert store.publish(COMMIT, [{"id": 2}]).rows == 1


def test_concurrent_publishers_do_not_overwrite(tmp_path: Path) -> None:
    gate = Barrier(2, timeout=10)

    def competing_rows(size: int) -> Iterator[Row]:
        gate.wait()
        for i in range(size):
            yield {"id": i}

    def publish(size: int) -> Dataset:
        return LocalDatasetStore(tmp_path).publish(COMMIT, competing_rows(size))

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(publish, [1, 2])
    assert first.manifest == second.manifest and first.rows == second.rows
    assert first.reused != second.reused
    assert len(list(LocalDatasetStore(tmp_path).read(MANIFEST))) == first.rows
    assert [p.name for p in (tmp_path / "datasets").iterdir()] == [COMMIT.key]


@pytest.mark.parametrize("bad_row", [{"other": 1}, {"id": float("inf")}, {"id": object()}])
def test_reject_invalid_data(tmp_path: Path, bad_row: Row) -> None:
    with pytest.raises(RuntimeFailure) as failure:
        LocalDatasetStore(tmp_path).publish(COMMIT, [{"id": 1}, bad_row])
    assert failure.value.code == "invalid_dataset"
    assert not (tmp_path / MANIFEST).exists()


@pytest.mark.parametrize("tamper", ["checksum", "count", "columns", "metadata", "part"])
def test_read_and_replay_verify_integrity(tmp_path: Path, tamper: str) -> None:
    store = LocalDatasetStore(tmp_path)
    store.publish(COMMIT, [{"id": 1}])
    path = tmp_path / MANIFEST
    data = json.loads(path.read_bytes())
    if tamper == "checksum":
        (path.parent / data["part"]).write_bytes(b'{"id":2}\n')
    elif tamper == "metadata":
        path.write_bytes(b"{")
    else:
        data.update(
            {"count": {"rows": 2}, "columns": {"columns": []}, "part": {"part": "../x"}}[tamper]
        )
        path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(RuntimeFailure) as failure:
        list(store.read(MANIFEST))
    assert failure.value.code == "invalid_dataset"
    with pytest.raises(RuntimeFailure):
        store.publish(COMMIT, [])


@pytest.mark.parametrize("prefix", ["../", "/", "datasets/../", "C:\\"])
def test_reject_noncanonical_references(tmp_path: Path, prefix: str) -> None:
    store = LocalDatasetStore(tmp_path)
    store.publish(COMMIT, [])
    with pytest.raises(RuntimeFailure):
        list(store.read(prefix + MANIFEST))


def test_no_symlink_traversal(tmp_path: Path) -> None:
    store = LocalDatasetStore(tmp_path / "store")
    other = tmp_path / "other"
    LocalDatasetStore(other).publish(COMMIT, [])
    (tmp_path / "store").mkdir()
    try:
        (tmp_path / "store/datasets").symlink_to(other / "datasets", target_is_directory=True)
    except OSError:
        pytest.skip("cannot create a symlink on this host")
    with pytest.raises(RuntimeFailure):
        list(store.read(MANIFEST))
    with pytest.raises(RuntimeFailure):
        store.publish(COMMIT, [])
