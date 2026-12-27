"""SQLite fixture that commits a batch and its replay receipt atomically."""

import json
import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import closing
from pathlib import Path

from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Commit, Receipt, Row, WriteMode


def _records(key: str, rows: Iterable[Row]) -> Iterator[tuple[str, int, str]]:
    for number, row in enumerate(rows, start=1):
        try:
            payload = json.dumps(row, allow_nan=False, separators=(",", ":"))
        except (ValueError, TypeError) as exc:
            raise RuntimeFailure("invalid_row") from exc
        yield key, number, payload


class FixtureTarget:
    def __init__(self, root: Path) -> None:
        self._path = root / "warehouse.sqlite3"

    def write(
        self,
        table: str,
        commit: Commit,
        rows: Iterable[Row],
        *,
        mode: WriteMode = "append",
        database: str | None = None,
    ) -> Receipt:
        if database is not None:
            raise RuntimeFailure("forbidden_database")
        if table != "dim_customers":
            raise RuntimeFailure("forbidden_table")
        if self._path.is_symlink():
            raise RuntimeFailure("target_unavailable")
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with closing(sqlite3.connect(self._path, timeout=30)) as db, db:
                # Reserve the writer slot before looking for a previous attempt.
                db.execute("BEGIN IMMEDIATE")
                return self._write_batch(db, commit, rows, mode=mode)
        except (sqlite3.Error, OSError) as exc:
            raise RuntimeFailure("target_unavailable") from exc

    @staticmethod
    def _write_batch(
        db: sqlite3.Connection,
        commit: Commit,
        rows: Iterable[Row],
        *,
        mode: WriteMode = "append",
    ) -> Receipt:
        db.execute(
            """CREATE TABLE IF NOT EXISTS receipts (
                commit_key TEXT PRIMARY KEY,
                fingerprint TEXT NOT NULL,
                row_count INTEGER NOT NULL
            )"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS dim_customers (
                commit_key TEXT NOT NULL,
                row_number INTEGER NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY (commit_key, row_number)
            )"""
        )
        previous = db.execute(
            "SELECT fingerprint, row_count FROM receipts WHERE commit_key = ?", (commit.key,)
        ).fetchone()
        if previous is not None:
            fingerprint, count = previous
            if fingerprint != commit.fingerprint:
                raise RuntimeFailure("commit_conflict")
            return Receipt(key=commit.key, rows=count, reused=True)

        if mode == "replace":
            db.execute("DELETE FROM dim_customers")

        count = db.executemany(
            "INSERT INTO dim_customers (commit_key, row_number, payload) VALUES (?, ?, ?)",
            _records(commit.key, rows),
        ).rowcount
        db.execute(
            "INSERT INTO receipts (commit_key, fingerprint, row_count) VALUES (?, ?, ?)",
            (commit.key, commit.fingerprint, count),
        )
        return Receipt(key=commit.key, rows=count)


def create(root: Path) -> FixtureTarget:
    return FixtureTarget(root)
