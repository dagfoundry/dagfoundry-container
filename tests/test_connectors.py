import json
import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

import pytest

from dagfoundry_container.connectors import fixture_source_v1, fixture_target_v1
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Commit, Receipt, Row

COMMIT = Commit(key="a" * 64, fingerprint="b" * 64)


def test_repeatable_customer_snapshots(tmp_path: Path) -> None:
    source = fixture_source_v1.create(tmp_path)
    rows = list(source.read("customers"))
    assert [row["customer_id"] for row in rows] == list(range(1, 101))
    assert rows == list(source.read("customers"))
    rows[-1]["customer_id"] = None
    assert rows == list(source.read("customers_invalid"))


def test_unauthorized_tables_fail_before_any_write(tmp_path: Path) -> None:
    with pytest.raises(RuntimeFailure) as error:
        list(fixture_source_v1.create(tmp_path).read("other"))
    assert error.value.code == "forbidden_table"
    with pytest.raises(RuntimeFailure) as error:
        fixture_target_v1.create(tmp_path).write("receipts", COMMIT, [])
    assert error.value.code == "forbidden_table"
    assert not (tmp_path / "warehouse.sqlite3").exists()


def test_commit_recovery_and_conflicting_replay(tmp_path: Path) -> None:
    source = fixture_source_v1.create(tmp_path)
    target = fixture_target_v1.create(tmp_path)
    receipt = target.write("dim_customers", COMMIT, source.read("customers"))
    assert receipt == Receipt(key=COMMIT.key, rows=100)

    def unavailable() -> Iterator[Row]:
        raise AssertionError("A committed batch must not read its input again")
        yield {}

    restarted = fixture_target_v1.create(tmp_path)
    assert restarted.write("dim_customers", COMMIT, unavailable()) == Receipt(
        COMMIT.key, 100, reused=True
    )
    changed = Commit(key=COMMIT.key, fingerprint="c" * 64)
    with pytest.raises(RuntimeFailure) as error:
        restarted.write("dim_customers", changed, unavailable())
    assert error.value.code == "commit_conflict"
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        saved = db.execute("SELECT payload FROM dim_customers ORDER BY row_number")
        assert [json.loads(row[0]) for row in saved] == list(source.read("customers"))


def test_partial_write_rolls_back_and_retry_succeeds(tmp_path: Path) -> None:
    def interrupted() -> Iterator[Row]:
        yield {"customer_id": 1}
        raise RuntimeFailure("invalid_dataset")

    target = fixture_target_v1.create(tmp_path)
    empty = Commit(key="0" * 64, fingerprint="1" * 64)
    assert target.write("dim_customers", empty, []).rows == 0
    with pytest.raises(RuntimeFailure) as error:
        target.write("dim_customers", COMMIT, interrupted())
    assert error.value.code == "invalid_dataset"
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (0,)
        assert db.execute("SELECT commit_key FROM receipts").fetchall() == [(empty.key,)]
    assert target.write("dim_customers", COMMIT, [{"customer_id": 1}]).rows == 1


def test_concurrent_attempts_publish_one_batch(tmp_path: Path) -> None:
    barrier = Barrier(2, timeout=15)

    def attempt() -> Receipt:
        target = fixture_target_v1.create(tmp_path)
        source = fixture_source_v1.create(tmp_path)
        barrier.wait()
        return target.write("dim_customers", COMMIT, source.read("customers"))

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(attempt) for _ in range(2)]
        assert {f.result() for f in futures} == {
            Receipt(COMMIT.key, 100),
            Receipt(COMMIT.key, 100, reused=True),
        }
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (100,)
        assert db.execute("SELECT row_count FROM receipts").fetchall() == [(100,)]
