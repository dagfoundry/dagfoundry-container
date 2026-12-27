"""Tests for ParamikoSftpClient, path safety, auth modes, and sftp.extract@1 CLI."""

import gzip
import io
import json
import sys
from pathlib import Path
from typing import Self
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.extractors.secrets import EnvSecretResolver
from dagfoundry_container.sftp.client import ParamikoSftpClient
from dagfoundry_container.sftp.contracts import (
    SftpConnectionConfig,
    SftpPasswordAuth,
    SftpPrivateKeyAuth,
)
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"


class FakeRemoteFile:
    def __init__(self, store: dict[str, bytes], path: str, mode: str) -> None:
        self._store = store
        self._path = path
        self._mode = mode
        self._buf = io.BytesIO(store.get(path, b"") if "r" in mode else b"")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        if "w" in self._mode:
            self._store[self._path] = self._buf.getvalue()

    def read(self, size: int = -1) -> bytes:
        return self._buf.read(size)

    def write(self, data: bytes) -> int:
        return self._buf.write(data)


class FakeSftpSession:
    def __init__(self, store: dict[str, bytes]) -> None:
        self._store = store
        self.closed = False

    def open(self, path: str, mode: str) -> FakeRemoteFile:
        if "r" in mode and path not in self._store:
            raise FileNotFoundError(path)
        return FakeRemoteFile(self._store, path, mode)

    def stat(self, path: str) -> object:
        if path not in self._store:
            raise FileNotFoundError(path)
        return object()

    def listdir(self, path: str) -> list[str]:
        prefix = path.rstrip("/") + "/"
        return [k.removeprefix(prefix) for k in self._store if k.startswith(prefix)]

    def close(self) -> None:
        self.closed = True


def _make_fake_paramiko(store: dict[str, bytes], log: list[tuple[str, object]]) -> object:
    class FakeKey:
        @staticmethod
        def from_private_key(
            buf: io.StringIO, password: str | None = None
        ) -> tuple[str, str | None]:
            return (buf.read(), password)

    class FakeSSHClient:
        def load_host_keys(self, path: str) -> None:
            log.append(("load_host_keys", path))

        def set_missing_host_key_policy(self, policy: object) -> None:
            log.append(("policy", type(policy).__name__))

        def connect(self, **kwargs: object) -> None:
            log.append(("connect", kwargs))

        def open_sftp(self) -> FakeSftpSession:
            return FakeSftpSession(store)

        def close(self) -> None:
            log.append(("close", None))

    class RejectPolicy:
        pass

    class AutoAddPolicy:
        pass

    return type(
        "FakeParamiko",
        (),
        {
            "SSHClient": FakeSSHClient,
            "RejectPolicy": RejectPolicy,
            "AutoAddPolicy": AutoAddPolicy,
            "Ed25519Key": FakeKey,
        },
    )


def test_sftp_client_password_auth_strict_host_keys_and_crud(monkeypatch):
    monkeypatch.setenv("SFTP_USER", "etl")
    monkeypatch.setenv("SFTP_PASS", "pw123")
    backing: dict[str, bytes] = {}
    log: list[tuple[str, object]] = []
    fake_paramiko = _make_fake_paramiko(backing, log)

    cfg = SftpConnectionConfig(
        host="sftp.example.invalid",
        port=2222,
        base_path="/exports",
        auth=SftpPasswordAuth(username_env="SFTP_USER", password_env="SFTP_PASS"),
        known_hosts_path="/etc/ssh/known_hosts",
        host_key_policy="strict",
    )
    client = ParamikoSftpClient(cfg, EnvSecretResolver(), loader=lambda: fake_paramiko)

    assert client.save("daily/sales.csv", b"id,amt\n1,10\n", overwrite=False) is True
    assert client.save("daily/sales.csv", b"overwrite", overwrite=False) is False
    assert client.get("daily/sales.csv") == b"id,amt\n1,10\n"
    assert client.list_dir("daily") == ["sales.csv"]
    with client.open("daily/sales.csv", chunk_size=4) as chunks:
        assert b"".join(chunks) == b"id,amt\n1,10\n"

    assert ("load_host_keys", "/etc/ssh/known_hosts") in log
    assert ("policy", "RejectPolicy") in log

    # Path traversal outside base_path is rejected
    with pytest.raises(RuntimeFailure, match="invalid_source_config"):
        client.get("../../etc/passwd")


def test_sftp_client_private_key_auth_and_missing_sdk(monkeypatch):
    monkeypatch.setenv("SFTP_USER", "etl")
    monkeypatch.setenv("SFTP_KEY", "-----BEGIN OPENSSH PRIVATE KEY-----")
    monkeypatch.setenv("SFTP_KEY_PASS", "passphrase")
    backing = {"/drop/file.jsonl": b'{"id":1}\n'}
    log: list[tuple[str, object]] = []
    fake_paramiko = _make_fake_paramiko(backing, log)

    cfg = SftpConnectionConfig(
        host="sftp.example.invalid",
        base_path="/drop",
        auth=SftpPrivateKeyAuth(
            username_env="SFTP_USER",
            private_key_env="SFTP_KEY",
            passphrase_env="SFTP_KEY_PASS",
        ),
        host_key_policy="auto_add",
    )
    client = ParamikoSftpClient(cfg, EnvSecretResolver(), loader=lambda: fake_paramiko)
    assert client.get("file.jsonl") == b'{"id":1}\n'
    connects = [kw for name, kw in log if name == "connect"]
    assert connects[0]["pkey"] == ("-----BEGIN OPENSSH PRIVATE KEY-----", "passphrase")  # type: ignore[index]

    with pytest.raises(ValidationError):
        SftpConnectionConfig(
            host="sftp.example.invalid",
            auth=SftpPasswordAuth(username_env="U", password_env="P"),
            host_key_policy="strict",
        )

    missing_client = ParamikoSftpClient(cfg, EnvSecretResolver())
    with (
        patch(
            "dagfoundry_container.sftp.client.importlib.import_module",
            side_effect=ImportError("no paramiko"),
        ),
        pytest.raises(RuntimeFailure, match="component_unavailable"),
    ):
        missing_client.get("file.jsonl")


def test_cli_sftp_extract_with_gzip_csv_normalization(tmp_path, monkeypatch):
    assert "paramiko" not in sys.modules
    ops = catalog()["operations"]
    assert isinstance(ops, dict) and "sftp.extract@1" in ops
    assert "paramiko" not in sys.modules

    monkeypatch.setenv("SFTP_USER", "etl")
    monkeypatch.setenv("SFTP_PASS", "pw123")
    raw = gzip.compress(b"id|name\r\n1|Alice\r\n2|Bob\r\n")
    backing = {"/inbound/customers.csv.gz": raw}
    fake_paramiko = _make_fake_paramiko(backing, [])

    sources = tmp_path / "sources.json"
    sources.write_text(
        json.dumps(
            {
                "partner_sftp": {
                    "operation": "sftp.extract@1",
                    "host": "sftp.example.invalid",
                    "base_path": "/inbound",
                    "remote_path": "customers.csv.gz",
                    "host_key_policy": "auto_add",
                    "auth": {
                        "kind": "password",
                        "username_env": "SFTP_USER",
                        "password_env": "SFTP_PASS",
                    },
                    "file": {
                        "compression": "gzip",
                        "format": {"kind": "delimited", "delimiter": "|"},
                    },
                }
            }
        )
    )
    monkeypatch.setenv("DAGFOUNDRY_SOURCES_FILE", str(sources))
    req = json.loads((EXAMPLES / "extract.json").read_text())
    req["operation"] = "sftp.extract@1"
    req["bindings"]["source"] = "partner_sftp"
    req["arguments"] = {}

    monkeypatch.setitem(sys.modules, "paramiko", fake_paramiko)
    line = execute(json.dumps(req), tmp_path)

    result = json.loads(line.removeprefix("DF_RESULT "))
    rows = list(LocalDatasetStore(tmp_path).read(result["outputs"]["records"]["manifest"]))
    assert rows == [{"id": "1", "name": "Alice"}, {"id": "2", "name": "Bob"}]
