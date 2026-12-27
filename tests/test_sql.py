"""Tests for the shared sql/ package: read-only SQL guard, named queries, and SqlTarget."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.ports import Commit
from dagfoundry_container.sql.client import validate_read_only_sql
from dagfoundry_container.sql.contracts import SqlTargetConfig
from dagfoundry_container.sql.target import SqlTarget
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, name FROM customers",
        "  -- leading comment\n  SELECT * FROM orders WHERE note != 'DROP TABLE x'; ",
        (
            "WITH totals AS (SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY 1) "
            "SELECT * FROM totals WHERE total >= :min_total"
        ),
    ],
)
def test_validate_read_only_sql_allows_safe_queries(sql):
    cleaned = validate_read_only_sql(sql)
    assert cleaned and not cleaned.endswith(";")


@pytest.mark.parametrize(
    "sql",
    [
        "",
        "DELETE FROM customers",
        "INSERT INTO customers VALUES (1, 'x')",
        "UPDATE customers SET name = 'y'",
        "DROP TABLE customers",
        "PRAGMA table_info(customers)",
        "SELECT 1; DROP TABLE customers",
        "WITH d AS (DELETE FROM customers RETURNING *) SELECT * FROM d",
    ],
)
def test_validate_read_only_sql_rejects_writes_and_multistatement(sql):
    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        validate_read_only_sql(sql)


def test_cli_database_extract_named_parameterized_query(tmp_path, monkeypatch):
    db_path = tmp_path / "analytics.sqlite"
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE TABLE orders (id INTEGER, region TEXT, amount REAL)")
        db.executemany(
            "INSERT INTO orders VALUES (?, ?, ?)",
            [(1, "US", 150.0), (2, "US", 50.0), (3, "EU", 200.0)],
        )
        db.commit()

    monkeypatch.setenv("ANALYTICS_DB_URL", f"sqlite:///{db_path.as_posix()}")
    sources = tmp_path / "sources.json"
    sources.write_text(
        json.dumps(
            {
                "analytics": {
                    "operation": "database.extract@1",
                    "url_env": "ANALYTICS_DB_URL",
                    "queries": {
                        "high_value_region": (
                            "SELECT id, amount FROM orders "
                            "WHERE region = :region AND amount >= :min_amount "
                            "ORDER BY id"
                        ),
                        "unsafe_query": "DELETE FROM orders",
                    },
                }
            }
        )
    )
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(sources))
    req = json.loads((EXAMPLES / "extract.json").read_text())
    req["bindings"]["source"] = "analytics"
    req["arguments"] = {
        "query": "high_value_region",
        "params": {"region": "US", "min_amount": 100.0},
    }

    line = execute(json.dumps(req), tmp_path)
    result = json.loads(line.removeprefix("DF_RESULT "))
    rows = list(LocalDatasetStore(tmp_path).read(result["outputs"]["records"]["manifest"]))
    assert rows == [{"id": 1, "amount": 150.0}]

    # Unknown query name fails cleanly
    bad_name = {
        **req,
        "context": req["context"] | {"task_id": "bad_query"},
        "arguments": {"query": "missing_query"},
    }
    with pytest.raises(RuntimeFailure, match="forbidden_query"):
        execute(json.dumps(bad_name), tmp_path)

    # Non-SELECT query rejected before execution
    unsafe = {
        **req,
        "context": req["context"] | {"task_id": "unsafe_query"},
        "arguments": {"query": "unsafe_query"},
    }
    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        execute(json.dumps(unsafe), tmp_path)


def test_sql_target_append_replay_conflict_and_replace(tmp_path, monkeypatch):
    db_path = tmp_path / "warehouse.sqlite"
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE TABLE report_summary (id INTEGER, region TEXT, total REAL)")
        db.commit()

    monkeypatch.setenv("WAREHOUSE_URL", f"sqlite:///{db_path.as_posix()}")
    target = SqlTarget(
        SqlTargetConfig(
            url_env="WAREHOUSE_URL",
            tables=["report_summary"],
            batch_size=1,
        )
    )

    c1 = Commit(key="1" * 64, fingerprint="a" * 64)
    r1 = target.write(
        "report_summary",
        c1,
        [{"id": 1, "region": "US", "total": 100.0}, {"id": 2, "region": "EU", "total": 200.0}],
    )
    assert r1.rows == 2 and r1.reused is False

    # Replay returns reused=True without duplicating rows
    r1_replay = target.write("report_summary", c1, [{"id": 99, "region": "X", "total": 0.0}])
    assert r1_replay.rows == 2 and r1_replay.reused is True

    # Different fingerprint on same commit key raises commit_conflict
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        target.write("report_summary", Commit(key="1" * 64, fingerprint="b" * 64), [])

    # Forbidden table rejected
    with pytest.raises(RuntimeFailure, match="forbidden_table"):
        target.write("other_table", Commit(key="2" * 64, fingerprint="c" * 64), [])

    # Append adds rows
    c2 = Commit(key="2" * 64, fingerprint="c" * 64)
    target.write("report_summary", c2, [{"id": 3, "region": "APAC", "total": 50.0}], mode="append")
    with closing(sqlite3.connect(db_path)) as db:
        assert db.execute("SELECT COUNT(*) FROM report_summary").fetchone() == (3,)

    # Replace atomically replaces table contents
    c3 = Commit(key="3" * 64, fingerprint="d" * 64)
    target.write("report_summary", c3, [{"id": 4, "region": "US", "total": 999.0}], mode="replace")
    with closing(sqlite3.connect(db_path)) as db:
        assert db.execute("SELECT id, region, total FROM report_summary").fetchall() == [
            (4, "US", 999.0)
        ]


def test_multi_database_server_selection_and_allowlist(monkeypatch):
    from unittest.mock import patch

    from sqlalchemy import URL

    from dagfoundry_container.contracts import DatabaseExtractArgs
    from dagfoundry_container.extractors.contracts import DatabaseSettings
    from dagfoundry_container.extractors.database import DatabaseExtractor
    from dagfoundry_container.extractors.secrets import EnvSecretResolver
    from dagfoundry_container.sql.contracts import DatabaseBasicAuth, DatabaseUrlAuth
    from dagfoundry_container.sql.engine import DefaultSqlEngineFactory

    monkeypatch.setenv("PG_USER", "reader")
    monkeypatch.setenv("PG_PASS", "pw")
    monkeypatch.setenv("PG_URL", "postgresql+psycopg://reader:pw@db.example.invalid:5432/defaultdb")

    seen_urls: list[object] = []

    def fake_create_engine(url, *, hide_parameters=False):
        assert hide_parameters is True
        seen_urls.append(url)
        return object()

    factory = DefaultSqlEngineFactory()
    secrets = EnvSecretResolver()

    basic_auth = DatabaseBasicAuth(
        drivername="postgresql+psycopg",
        host="db.example.invalid",
        port=5432,
        username_env="PG_USER",
        password_env="PG_PASS",
    )
    with patch("dagfoundry_container.sql.engine.create_engine", fake_create_engine):
        factory.create(basic_auth, secrets, database="sales")
        factory.create(basic_auth, secrets, database="billing")
        factory.create(DatabaseUrlAuth(url_env="PG_URL"), secrets, database="analytics")

    assert [u.database for u in seen_urls if isinstance(u, URL)] == [
        "sales",
        "billing",
        "analytics",
    ]

    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        factory.create(basic_auth, secrets)

    # Allowlist enforcement in DatabaseExtractor and SqlTarget
    extractor = DatabaseExtractor(
        settings=DatabaseSettings(
            auth=basic_auth,
            databases=["sales", "billing"],
            queries={"q": "SELECT 1"},
        ),
        arguments=DatabaseExtractArgs(database="admin", query="q"),
    )
    with pytest.raises(RuntimeFailure, match="forbidden_database"):
        list(extractor.extract())

    target = SqlTarget(
        SqlTargetConfig(
            auth=basic_auth,
            databases=["sales"],
            tables=["report_summary"],
        )
    )
    with pytest.raises(RuntimeFailure, match="forbidden_database"):
        target.write(
            "report_summary",
            Commit(key="9" * 64, fingerprint="9" * 64),
            [],
            database="admin",
        )
