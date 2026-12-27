"""Exercise all four extractors through the same public CLI and dataset store."""

import base64
import io
import json
import sqlite3
import sys
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import patch

import boto3
import httpx
import pytest
from botocore.response import StreamingBody
from botocore.stub import Stubber

from dagfoundry_container.cli import execute, main
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"
REST = {"operation": "rest.extract@1", "url": "https://example.invalid/items"}
GQL = {
    "operation": "graphql.extract@1",
    "url": "https://example.invalid/graphql",
    "query": "{ items { id } }",
    "records_path": ["items"],
}
DB = {"operation": "database.extract@1", "url_env": "TEST_DATABASE_URL", "tables": ["customers"]}
S3 = {"operation": "s3.extract@1", "bucket": "test-bucket", "key": "items.jsonl"}


@pytest.fixture
def invoke(monkeypatch, tmp_path):
    path = tmp_path / "sources.json"
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(path))

    def run(config, arguments=None, operation=None):
        path.write_text(json.dumps({"example": config}))
        request = json.loads((EXAMPLES / "extract.json").read_text())
        request.update(operation=operation or config["operation"], arguments=arguments or {})
        request["bindings"]["source"] = "example"
        line = execute(json.dumps(request), tmp_path)
        result = json.loads(line.removeprefix("DF_RESULT "))
        dataset = result["outputs"]["records"]
        rows = list(LocalDatasetStore(tmp_path).read(dataset["manifest"]))
        assert result["metrics"]["dataset_rows"] == len(rows)
        return rows, result["metrics"]["rows_written"]

    return run


@pytest.fixture
def mock_http(monkeypatch):
    client = httpx.Client

    def install(handler):
        transport = httpx.MockTransport(handler)
        monkeypatch.setattr(httpx, "Client", lambda **kw: client(transport=transport, **kw))

    return install


def test_rest_pages_auth_and_replay(mock_http, invoke, monkeypatch):
    calls = []

    def serve(request):
        assert request.method == "GET"
        assert request.headers["Authorization"] == "Bearer test-token"
        assert request.url.params["size"] == "1"
        page = int(request.url.params["page"])
        calls.append(page)
        return httpx.Response(200, json={"result": [{"id": page}] if page < 3 else []})

    mock_http(serve)
    monkeypatch.setenv("TEST_TOKEN", "test-token")
    settings = REST | {
        "url": REST["url"] + "?size=1",
        "records_path": ["result"],
        "page_param": "page",
        "bearer_token_env": "TEST_TOKEN",
    }
    rows = [{"id": 1}, {"id": 2}]
    assert invoke(settings) == (rows, 2)
    monkeypatch.delenv("TEST_TOKEN")
    assert invoke(settings) == (rows, 0)
    with pytest.raises(RuntimeFailure, match="commit_conflict"):
        invoke(settings | {"url": REST["url"]})
    assert calls == [1, 2, 3]


def test_rest_never_follows_redirects(mock_http, invoke):
    def redirect(request):
        assert request.url.host == "example.invalid"
        return httpx.Response(302, headers={"Location": "https://other.invalid"})

    mock_http(redirect)
    with pytest.raises(RuntimeFailure, match="source_request_failed"):
        invoke(REST)


def test_page_limit_aborts_publication(invoke, mock_http, tmp_path):
    mock_http(lambda req: httpx.Response(200, json=[{"id": 1}]))
    with pytest.raises(RuntimeFailure, match="source_page_limit"):
        invoke(REST | {"page_param": "page", "max_pages": 2})
    assert not list(tmp_path.rglob("manifest.json"))


def test_graphql_connection(invoke, mock_http):
    seen = []

    def serve(request):
        assert request.method == "POST"
        body = json.loads(request.content)
        seen.append(body["variables"].get("after"))
        page = len(seen)
        info = {"hasNextPage": page == 1, "endCursor": str(page)}
        return httpx.Response(
            200, json={"data": {"items": {"nodes": [{"id": page}], "pageInfo": info}}}
        )

    mock_http(serve)
    settings = GQL | {
        "query": "query Read($after:String){items(after:$after){nodes{id} pageInfo{hasNextPage endCursor}}}",
        "cursor_variable": "after",
    }
    assert invoke(settings) == ([{"id": 1}, {"id": 2}], 2)
    assert seen == [None, "1"]


@pytest.mark.parametrize("query", ["mutation { delete }", "subscription { event }", "{"])
def test_graphql_rejects_non_queries(invoke, query):
    with (
        patch("httpx.Client") as client,
        pytest.raises(RuntimeFailure, match="invalid_source_config"),
    ):
        invoke(GQL | {"query": query})
    client.assert_not_called()


def test_graphql_rejects_partial_data(invoke, mock_http, tmp_path):
    body = {"errors": [{"message": "error"}], "data": {"items": [{"id": 1}]}}
    mock_http(lambda req: httpx.Response(200, json=body))
    with pytest.raises(RuntimeFailure, match="graphql_query_failed"):
        invoke(GQL)
    assert not list(tmp_path.rglob("manifest.json"))


def test_database_table_allowlist_and_batches(invoke, tmp_path, monkeypatch):
    path = tmp_path / "test.sqlite"
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE customers (id INTEGER, name TEXT)")
        db.executemany("INSERT INTO customers VALUES (?, ?)", [(1, "A"), (2, "B")])
        db.commit()
    monkeypatch.setenv("TEST_DATABASE_URL", f"sqlite:///{path.as_posix()}")
    with pytest.raises(RuntimeFailure, match="forbidden_table"):
        invoke(DB, {"table": "private_table"})
    assert invoke(DB | {"batch_size": 1}, {"table": "customers"}) == (
        [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}],
        2,
    )


@pytest.mark.parametrize("malformed", [False, True])
def test_s3_stream_and_cleanup(invoke, malformed, tmp_path):
    client = boto3.client(
        "s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
    )
    params = {"Bucket": S3["bucket"], "Key": S3["key"], "VersionId": "v1"}
    data = json.dumps({"name": "x" * 65536}).encode() + b"\r\n"
    data += b"bad" if malformed else b'{"name":"final"}'
    stream = io.BytesIO(data)
    stub = Stubber(client)
    stub.add_response("get_object", {"Body": StreamingBody(stream, len(data))}, params)
    with stub, patch("boto3.client", return_value=client):
        if malformed:
            with pytest.raises(RuntimeFailure, match="invalid_source_data"):
                invoke(S3 | {"version_id": "v1"})
            assert not list(tmp_path.rglob("manifest.json"))
        else:
            rows, count = invoke(S3 | {"version_id": "v1"})
            assert count == 2 and rows == [{"name": "x" * 65536}, {"name": "final"}]
    stub.assert_no_pending_responses()
    assert stream.closed


@pytest.mark.parametrize(
    "settings, arguments, operation, error",
    [
        (REST, {}, "s3.extract@1", "unknown_binding"),
        (S3, {"key": "other"}, None, "invalid_request"),
        (GQL, {"query": "{ private }"}, None, "invalid_request"),
        (REST, {"url": "https://other.invalid"}, None, "invalid_request"),
        (REST | {"factory": "os:system"}, {}, None, "invalid_source_config"),
        (REST | {"url": "http://example.invalid"}, {}, None, "invalid_source_config"),
        (DB, {"table": "customers", "sql": "SELECT 1"}, None, "invalid_request"),
    ],
)
def test_validation_before_import(invoke, settings, arguments, operation, error):
    with (
        patch("dagfoundry_container.local.resolve") as loader,
        pytest.raises(RuntimeFailure, match=error),
    ):
        invoke(settings, arguments, operation)
    loader.assert_not_called()


def test_http_failure_never_logs_secrets_or_data(mock_http, tmp_path, monkeypatch, capsys):
    config = tmp_path / "sources.json"
    config.write_text(json.dumps({"items": REST | {"bearer_token_env": "TEST_TOKEN"}}))
    request = json.loads((EXAMPLES / "extract.json").read_text())
    request.update(operation=REST["operation"], arguments={})
    request["bindings"]["source"] = "items"
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(config))
    monkeypatch.setenv("DAGFOUNDRY_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("TEST_TOKEN", "DO-NOT-PRINT")
    monkeypatch.setenv("DAGFOUNDRY_REQUEST", json.dumps(request))
    monkeypatch.setattr(sys, "argv", ["dagfoundry-container", "run"])
    mock_http(lambda req: httpx.Response(401, text="sensitive-data"))
    assert main() == 1
    out, err = capsys.readouterr()
    assert not out
    assert err.strip() == 'DF_ERROR {"code": "source_request_failed"}'


@pytest.mark.parametrize(
    "auth, expected_header, expected_query",
    [
        (
            {
                "kind": "api_key",
                "key_env": "API_KEY",
                "name": "X-API-Key",
                "location": "header",
                "prefix": "ApiKey",
            },
            "ApiKey secret-key",
            None,
        ),
        (
            {
                "kind": "api_key",
                "key_env": "API_KEY",
                "name": "api_key",
                "location": "query",
            },
            None,
            "secret-key",
        ),
    ],
)
def test_http_auth_api_key(mock_http, invoke, monkeypatch, auth, expected_header, expected_query):
    monkeypatch.setenv("API_KEY", "secret-key")
    seen_headers = []
    seen_queries = []

    def serve(request):
        seen_headers.append(request.headers.get("X-API-Key"))
        seen_queries.append(request.url.params.get("api_key"))
        return httpx.Response(200, json=[{"id": 1}])

    mock_http(serve)
    assert invoke(REST | {"auth": auth}) == ([{"id": 1}], 1)
    assert seen_headers == [expected_header]
    assert seen_queries == [expected_query]


def test_graphql_basic_auth(mock_http, invoke, monkeypatch):
    monkeypatch.setenv("GQL_USER", "alice")
    monkeypatch.setenv("GQL_PASS", "s3cr3t")
    expected = "Basic " + base64.b64encode(b"alice:s3cr3t").decode("ascii")

    def serve(request):
        assert request.headers["Authorization"] == expected
        return httpx.Response(200, json={"data": {"items": [{"id": 7}]}})

    mock_http(serve)
    auth = {"kind": "basic", "username_env": "GQL_USER", "password_env": "GQL_PASS"}
    assert invoke(GQL | {"auth": auth}) == ([{"id": 7}], 1)


def test_http_oauth2_client_credentials_caches_and_refreshes_on_401(mock_http, invoke, monkeypatch):
    monkeypatch.setenv("OAUTH_ID", "client-1")
    monkeypatch.setenv("OAUTH_SECRET", "top-secret")
    token_calls = 0
    api_calls = 0

    def serve(request):
        nonlocal token_calls, api_calls
        if request.url == httpx.URL("https://auth.example.invalid/oauth/token"):
            token_calls += 1
            body = request.content.decode("utf-8")
            assert "grant_type=client_credentials" in body
            assert "client_id=client-1" in body
            assert "client_secret=top-secret" in body
            assert "scope=read%3Aitems" in body
            assert "audience=https%3A%2F%2Fapi.example.invalid" in body
            return httpx.Response(200, json={"access_token": f"tok-{token_calls}"})

        api_calls += 1
        page = int(request.url.params["page"])
        if page == 2 and request.headers["Authorization"] == "Bearer tok-1":
            return httpx.Response(401)
        expected = "Bearer tok-1" if page == 1 else "Bearer tok-2"
        assert request.headers["Authorization"] == expected
        return httpx.Response(200, json=[{"id": page}] if page < 3 else [])

    mock_http(serve)
    auth = {
        "kind": "oauth2_client_credentials",
        "token_url": "https://auth.example.invalid/oauth/token",
        "client_id_env": "OAUTH_ID",
        "client_secret_env": "OAUTH_SECRET",
        "scope": "read:items",
        "audience": "https://api.example.invalid",
    }
    rows, written = invoke(REST | {"page_param": "page", "auth": auth})
    assert (rows, written) == ([{"id": 1}, {"id": 2}], 2)
    assert token_calls == 2
    assert api_calls == 4


def test_database_auth_strategies(monkeypatch):
    from sqlalchemy import URL

    from dagfoundry_container.extractors.auth.database import DefaultDatabaseEngineFactory
    from dagfoundry_container.extractors.contracts import (
        DatabaseBasicAuth,
        DatabaseTokenAuth,
        DatabaseUrlAuth,
    )
    from dagfoundry_container.extractors.secrets import EnvSecretResolver

    monkeypatch.setenv("DB_URL", "sqlite:///:memory:")
    monkeypatch.setenv("DB_USER", "svc_reader")
    monkeypatch.setenv("DB_PASS", "p@ss:word")
    monkeypatch.setenv("DB_TOKEN", "iam-short-lived-token")

    captured: list[tuple[object, bool]] = []

    def fake_create_engine(url, *, hide_parameters=False):
        captured.append((url, hide_parameters))
        return object()

    factory = DefaultDatabaseEngineFactory()
    secrets = EnvSecretResolver()

    with patch("dagfoundry_container.sql.engine.create_engine", fake_create_engine):
        factory.create(DatabaseUrlAuth(url_env="DB_URL"), secrets)
        factory.create(
            DatabaseBasicAuth(
                drivername="postgresql+psycopg",
                host="db.example.invalid",
                port=5432,
                database="analytics",
                username_env="DB_USER",
                password_env="DB_PASS",
                query={"sslmode": "require"},
            ),
            secrets,
        )
        factory.create(
            DatabaseTokenAuth(
                drivername="postgresql+psycopg",
                host="db.example.invalid",
                database="analytics",
                username="iam_user",
                token_env="DB_TOKEN",
            ),
            secrets,
        )

    assert captured[0] == ("sqlite:///:memory:", True)
    basic_url, basic_hide = captured[1]
    assert basic_hide is True and isinstance(basic_url, URL)
    assert basic_url.username == "svc_reader"
    assert basic_url.password == "p@ss:word"
    assert basic_url.host == "db.example.invalid"
    assert basic_url.port == 5432
    assert basic_url.database == "analytics"
    assert dict(basic_url.query) == {"sslmode": "require"}

    token_url, token_hide = captured[2]
    assert token_hide is True and isinstance(token_url, URL)
    assert token_url.username == "iam_user"
    assert token_url.password == "iam-short-lived-token"


@pytest.mark.parametrize(
    "config",
    [
        REST
        | {
            "bearer_token_env": "A",
            "auth": {"kind": "bearer", "token_env": "B"},
        },
        REST
        | {
            "auth": {
                "kind": "oauth2_client_credentials",
                "token_url": "http://insecure.invalid/token",
                "client_id_env": "ID",
                "client_secret_env": "SECRET",
            }
        },
        {"operation": "database.extract@1", "tables": ["customers"]},
        DB | {"auth": {"kind": "url", "url_env": "OTHER_URL"}},
    ],
)
def test_invalid_auth_configs_rejected_before_import(invoke, config):
    with (
        patch("dagfoundry_container.local.resolve") as loader,
        pytest.raises(RuntimeFailure, match="invalid_source_config"),
    ):
        invoke(
            config, {"table": "customers"} if config["operation"] == "database.extract@1" else {}
        )
    loader.assert_not_called()


def test_file_secret_resolver(tmp_path):
    from dagfoundry_container.extractors.secrets import FileSecretResolver

    (tmp_path / "api_token").write_text("my-secret\n", encoding="utf-8")
    (tmp_path / "empty").write_text("   \n", encoding="utf-8")
    resolver = FileSecretResolver(tmp_path)

    assert resolver.get("api_token") == "my-secret"
    with pytest.raises(RuntimeFailure, match="missing_source_secret"):
        resolver.get("missing")
    with pytest.raises(RuntimeFailure, match="missing_source_secret"):
        resolver.get("empty")
    with pytest.raises(RuntimeFailure, match="missing_source_secret"):
        resolver.get("../escape")


def test_rest_extractor_dependency_injection():
    from dagfoundry_container.contracts import Empty
    from dagfoundry_container.extractors.contracts import BearerAuth, RestSettings
    from dagfoundry_container.extractors.rest import RestApiExtractor

    class DictSecrets:
        def __init__(self, values: dict[str, str]) -> None:
            self._values = values

        def get(self, name: str) -> str:
            return self._values[name]

    class FakeSession:
        def fetch(self, url, payload=None):
            return {"items": [{"url": str(url)}]}

    class FakeSessionFactory:
        def __init__(self) -> None:
            self.seen_token: str | None = None

        @contextmanager
        def open(self, settings, secrets):
            auth = settings.resolved_auth()
            assert isinstance(auth, BearerAuth)
            self.seen_token = secrets.get(auth.token_env)
            yield FakeSession()

    sessions = FakeSessionFactory()
    extractor = RestApiExtractor(
        settings=RestSettings(
            url="https://example.invalid/data",
            auth=BearerAuth(token_env="TOKEN"),
            records_path=["items"],
        ),
        arguments=Empty(),
        secrets=DictSecrets({"TOKEN": "injected-secret"}),
        sessions=sessions,
    )
    assert list(extractor.extract()) == [{"url": "https://example.invalid/data"}]
    assert sessions.seen_token == "injected-secret"
