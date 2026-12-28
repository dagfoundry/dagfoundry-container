"""Tests for production wiring in local.py and report.deliver@1 (Cloud, SFTP, Email)."""

import io
import json
import sqlite3
import sys
from collections.abc import Generator, Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Self
from unittest.mock import patch

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.cloud_storage.ports import ObjectNotFound
from dagfoundry_container.cloud_storage.registry import DefaultObjectStoreFactory

EXAMPLES = Path(__file__).parents[1] / "examples"


class MemoryObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    @contextmanager
    def open(
        self,
        key: str,
        *,
        version_id: str | None = None,
        chunk_size: int = 65536,
    ) -> Generator[Iterator[bytes], None, None]:
        _ = (version_id, chunk_size)
        data = self.objects[key]
        yield iter([data])

    def get(self, key: str, *, version_id: str | None = None) -> bytes:
        _ = version_id
        if key not in self.objects:
            raise ObjectNotFound()
        return self.objects[key]

    def save(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        overwrite: bool = True,
    ) -> bool:
        _ = content_type
        if not overwrite and key in self.objects:
            return False
        self.objects[key] = data
        return True


def test_production_wiring_secrets_dir_and_sql_target(tmp_path, monkeypatch):
    db_path = tmp_path / "prod_warehouse.sqlite"
    with closing(sqlite3.connect(db_path)) as db:
        db.execute("CREATE TABLE dim_customers (customer_id INTEGER, name TEXT, email TEXT)")
        db.commit()

    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    (secrets_dir / "PROD_WH_URL").write_text(f"sqlite:///{db_path.as_posix()}\n", encoding="utf-8")
    targets_file = tmp_path / "targets.json"
    targets_file.write_text(
        json.dumps(
            {
                "prod_wh": {
                    "url_env": "PROD_WH_URL",
                    "tables": ["dim_customers"],
                    "batch_size": 25,
                }
            }
        )
    )
    monkeypatch.setenv("DAGFOUNDRY_SECRETS_DIR", str(secrets_dir))
    monkeypatch.setenv("DAGFOUNDRY_TARGETS_FILE", str(targets_file))

    base_req = json.loads((EXAMPLES / "extract.json").read_text())
    extracted = json.loads(execute(json.dumps(base_req), tmp_path).removeprefix("DF_RESULT "))

    load_req = {
        **base_req,
        "operation": "warehouse.load@1",
        "context": base_req["context"] | {"task_id": "load_prod"},
        "bindings": {"store": "staging", "target": "prod_wh"},
        "inputs": extracted["outputs"],
        "arguments": {"table": "dim_customers", "mode": "replace"},
    }
    loaded = json.loads(execute(json.dumps(load_req), tmp_path).removeprefix("DF_RESULT "))
    assert loaded["metrics"] == {"batch_rows": 100, "rows_written": 100}
    with closing(sqlite3.connect(db_path)) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (100,)


def test_cloud_store_wiring_and_report_deliver_to_cloud_sftp_email(tmp_path, monkeypatch):
    ops = catalog()["operations"]
    assert isinstance(ops, dict) and "report.deliver@1" in ops

    staging_store = MemoryObjectStore()
    delivery_store = MemoryObjectStore()

    store_file = tmp_path / "stores.json"
    store_file.write_text(
        json.dumps(
            {
                "cloud_staging": {
                    "provider": "s3",
                    "bucket": "staging-bucket",
                    "prefix": "env/prod",
                }
            }
        )
    )
    delivery_file = tmp_path / "delivery.json"
    delivery_file.write_text(
        json.dumps(
            {
                "client_s3": {
                    "kind": "cloud_storage",
                    "storage": {"provider": "s3", "bucket": "client-drop"},
                    "prefix": "reports/daily",
                },
                "client_sftp": {
                    "kind": "sftp",
                    "connection": {
                        "host": "sftp.client.invalid",
                        "base_path": "/outbound",
                        "host_key_policy": "auto_add",
                        "auth": {
                            "kind": "password",
                            "username_env": "SFTP_U",
                            "password_env": "SFTP_P",
                        },
                    },
                    "directory": "daily",
                },
                "client_email": {
                    "kind": "email",
                    "transport": {
                        "provider": "smtp",
                        "host": "smtp.example.invalid",
                        "port": 587,
                        "security": "plain",
                        "sender": "reports@example.invalid",
                    },
                },
            }
        )
    )
    monkeypatch.setenv("DAGFOUNDRY_STORE_FILE", str(store_file))
    monkeypatch.setenv("DAGFOUNDRY_DELIVERY_FILE", str(delivery_file))
    monkeypatch.setenv("SFTP_U", "u")
    monkeypatch.setenv("SFTP_P", "p")

    def fake_object_store(_self, config, _secrets):
        return staging_store if config.bucket == "staging-bucket" else delivery_store

    base_req = json.loads((EXAMPLES / "extract.json").read_text())
    base_req["bindings"]["store"] = "cloud_staging"

    with patch.object(DefaultObjectStoreFactory, "create", fake_object_store):
        # 1. Extract into cloud ObjectDatasetStore
        extracted = json.loads(execute(json.dumps(base_req), tmp_path).removeprefix("DF_RESULT "))

        # 2. Generate report into cloud ObjectReportStore
        report_req = {
            **base_req,
            "operation": "report.generate@1",
            "context": base_req["context"] | {"task_id": "gen_report"},
            "bindings": {"store": "cloud_staging"},
            "inputs": extracted["outputs"],
            "arguments": {
                "filename": "customers.csv",
                "columns": [
                    {"source": "customer_id", "header": "ID"},
                    {"source": "name", "header": "Customer"},
                ],
                "format": {"kind": "delimited"},
            },
        }
        generated = json.loads(execute(json.dumps(report_req), tmp_path).removeprefix("DF_RESULT "))
        assert generated["outputs"]["report"]["store"] == "cloud_staging"

        # 3a. Deliver report to client S3 bucket
        deliver_s3 = {
            **base_req,
            "operation": "report.deliver@1",
            "context": base_req["context"] | {"task_id": "deliver_s3"},
            "bindings": {"store": "cloud_staging", "target": "client_s3"},
            "inputs": generated["outputs"],
            "arguments": {"path": "2026-12-27/customers.csv"},
        }
        s3_res = json.loads(execute(json.dumps(deliver_s3), tmp_path).removeprefix("DF_RESULT "))
        assert s3_res["metrics"]["delivered"] == 1
        assert "reports/daily/2026-12-27/customers.csv" in delivery_store.objects
        assert b"ID,Customer" in delivery_store.objects["reports/daily/2026-12-27/customers.csv"]

        # 3b. Deliver report via SFTP
        sftp_files: dict[str, bytes] = {}

        class FakeRemoteFile:
            def __init__(self, path: str) -> None:
                self._path = path
                self._buf = io.BytesIO()

            def __enter__(self) -> Self:
                return self

            def __exit__(self, *args: object) -> None:
                sftp_files[self._path] = self._buf.getvalue()

            def write(self, data: bytes) -> int:
                return self._buf.write(data)

        class FakeSftp:
            def open(self, path: str, mode: str) -> FakeRemoteFile:
                _ = mode
                return FakeRemoteFile(path)

            def close(self) -> None:
                pass

        class FakeSSH:
            def set_missing_host_key_policy(self, _p: object) -> None:
                pass

            def connect(self, **_kw: object) -> None:
                pass

            def open_sftp(self) -> FakeSftp:
                return FakeSftp()

            def close(self) -> None:
                pass

        fake_paramiko = type("FP", (), {"SSHClient": FakeSSH, "AutoAddPolicy": object})
        monkeypatch.setitem(sys.modules, "paramiko", fake_paramiko)
        deliver_sftp = {
            **deliver_s3,
            "context": base_req["context"] | {"task_id": "deliver_sftp"},
            "bindings": {"store": "cloud_staging", "target": "client_sftp"},
            "arguments": {},
        }
        sftp_res = json.loads(
            execute(json.dumps(deliver_sftp), tmp_path).removeprefix("DF_RESULT ")
        )
        assert sftp_res["metrics"]["delivered"] == 1
        assert "/outbound/daily/customers.csv" in sftp_files

        # 3c. Deliver report via Email
        sent_messages: list[object] = []

        class FakeSMTP:
            def __enter__(self) -> Self:
                return self

            def __exit__(self, *args: object) -> None:
                pass

            def send_message(self, msg: object, **_kw: object) -> None:
                sent_messages.append(msg)

        deliver_email = {
            **deliver_s3,
            "context": base_req["context"] | {"task_id": "deliver_email"},
            "bindings": {"store": "cloud_staging", "target": "client_email"},
            "arguments": {
                "email": {
                    "to": ["client@example.invalid"],
                    "subject": "Customers Report",
                    "text_body": "Attached.",
                }
            },
        }
        with patch("smtplib.SMTP", return_value=FakeSMTP()):
            email_res = json.loads(
                execute(json.dumps(deliver_email), tmp_path).removeprefix("DF_RESULT ")
            )
        assert email_res["metrics"]["delivered"] == 1
        assert len(sent_messages) == 1
