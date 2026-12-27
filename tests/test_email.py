"""Tests for SMTP/email transport, MIME & report attachment builder, and notify.email@1 CLI."""

import base64
import json
import smtplib
from pathlib import Path
from typing import Self
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.email.backends.smtp import SmtpEmailTransport
from dagfoundry_container.email.builder import build_mime_message, render_dataset_attachment
from dagfoundry_container.email.contracts import (
    EmailAttachmentSpec,
    EmailSpec,
    SmtpConfig,
    SmtpLoginAuth,
    SmtpOAuth2Auth,
)
from dagfoundry_container.email.ports import EmailAttachment, EmailMessage
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.extractors.secrets import EnvSecretResolver
from dagfoundry_container.ports import Commit
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"


class FakeSmtpServer:
    def __init__(self, *, auth_code: int = 235, fail_send: bool = False) -> None:
        self.events: list[tuple[str, object]] = []
        self.auth_code = auth_code
        self.fail_send = fail_send

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.events.append(("quit", None))

    def ehlo(self) -> None:
        self.events.append(("ehlo", None))

    def starttls(self, *, context: object = None) -> None:
        self.events.append(("starttls", context is not None))

    def login(self, user: str, password: str) -> None:
        self.events.append(("login", (user, password)))

    def docmd(self, cmd: str, args: str) -> tuple[int, bytes]:
        self.events.append(("docmd", (cmd, args)))
        return self.auth_code, b"OK"

    def send_message(self, msg: object, *, from_addr: str, to_addrs: list[str]) -> None:
        if self.fail_send:
            raise smtplib.SMTPException("relay rejected")
        self.events.append(("send_message", (from_addr, to_addrs, msg)))


def test_mime_builder_multipart_with_attachment_and_header_guard():
    msg = EmailMessage(
        sender="reports@example.invalid",
        to=("alice@example.invalid",),
        cc=("bob@example.invalid",),
        bcc=("audit@example.invalid",),
        reply_to="noreply@example.invalid",
        subject="Daily Report",
        text_body="Plain summary",
        html_body="<p>HTML summary</p>",
        attachments=(EmailAttachment("report.csv", b"id,name\r\n1,Alice\r\n", "text/csv"),),
    )
    mime, msg_id = build_mime_message(msg)
    assert msg_id.startswith("<") and msg_id.endswith(">")
    assert mime["From"] == "reports@example.invalid"
    assert mime["To"] == "alice@example.invalid"
    assert mime["Cc"] == "bob@example.invalid"
    assert mime["Bcc"] is None
    assert mime["Reply-To"] == "noreply@example.invalid"
    assert mime["Subject"] == "Daily Report"
    attachments = list(mime.iter_attachments())
    assert len(attachments) == 1
    assert attachments[0].get_filename() == "report.csv"

    with pytest.raises(ValidationError):
        EmailSpec(to=["a@b.com"], subject="Bad\r\nBcc: evil@x.com", text_body="hi")
    with pytest.raises(ValidationError):
        EmailSpec(to=["a@b.com"], subject="No body")


def test_render_dataset_attachment_formats_and_size_limit():
    rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

    csv_att, count = render_dataset_attachment(rows, EmailAttachmentSpec(filename="r.csv"))
    assert count == 2 and csv_att.mime_type == "text/csv"
    assert b"id,name" in csv_att.content and b"1,Alice" in csv_att.content

    json_att, _ = render_dataset_attachment(
        rows, EmailAttachmentSpec(filename="r.json", format="json")
    )
    assert json.loads(json_att.content) == rows

    jsonl_att, _ = render_dataset_attachment(
        rows, EmailAttachmentSpec(filename="r.jsonl", format="jsonl")
    )
    assert len(jsonl_att.content.strip().splitlines()) == 2

    with pytest.raises(RuntimeFailure, match="attachment_too_large"):
        render_dataset_attachment(rows, EmailAttachmentSpec(filename="tiny.csv", max_bytes=5))


def test_smtp_transport_starttls_login_and_allowlist(monkeypatch):
    monkeypatch.setenv("SMTP_USER", "mailer")
    monkeypatch.setenv("SMTP_PASS", "s3cr3t")
    server = FakeSmtpServer()
    cfg = SmtpConfig(
        host="smtp.example.invalid",
        port=587,
        security="starttls",
        sender="reports@example.invalid",
        auth=SmtpLoginAuth(username_env="SMTP_USER", password_env="SMTP_PASS"),
        allowed_domains=["example.invalid"],
        allowed_recipients=["partner@trusted.org"],
    )
    transport = SmtpEmailTransport(
        config=cfg,
        secrets=EnvSecretResolver(),
        smtp_factory=lambda _cfg: server,
    )
    delivery = transport.send(
        EmailMessage(
            sender=cfg.sender,
            to=("alice@example.invalid", "partner@trusted.org"),
            subject="Hello",
            text_body="Body",
        )
    )
    assert delivery.recipients == 2
    assert ("starttls", True) in server.events
    assert ("login", ("mailer", "s3cr3t")) in server.events

    with pytest.raises(RuntimeFailure, match="forbidden_recipient"):
        transport.send(
            EmailMessage(
                sender=cfg.sender,
                to=("intruder@untrusted.net",),
                subject="Blocked",
                text_body="Body",
            )
        )


def test_smtp_transport_oauth2_and_failure_mapping(monkeypatch):
    monkeypatch.setenv("SMTP_USER", "svc@example.invalid")
    monkeypatch.setenv("SMTP_TOKEN", "oauth-token")
    server = FakeSmtpServer()
    cfg = SmtpConfig(
        host="smtp.example.invalid",
        port=465,
        security="ssl",
        sender="svc@example.invalid",
        auth=SmtpOAuth2Auth(username_env="SMTP_USER", token_env="SMTP_TOKEN"),
    )
    transport = SmtpEmailTransport(
        config=cfg,
        secrets=EnvSecretResolver(),
        smtp_factory=lambda _cfg: server,
    )
    transport.send(
        EmailMessage(
            sender=cfg.sender,
            to=("alice@example.invalid",),
            subject="OAuth",
            text_body="Hi",
        )
    )
    expected_b64 = base64.b64encode(
        b"user=svc@example.invalid\x01auth=Bearer oauth-token\x01\x01"
    ).decode("ascii")
    assert ("docmd", ("AUTH", f"XOAUTH2 {expected_b64}")) in server.events

    failing = SmtpEmailTransport(
        config=cfg,
        secrets=EnvSecretResolver(),
        smtp_factory=lambda _cfg: FakeSmtpServer(fail_send=True),
    )
    with pytest.raises(RuntimeFailure, match="email_send_failed"):
        failing.send(
            EmailMessage(
                sender=cfg.sender,
                to=("alice@example.invalid",),
                subject="Fail",
                text_body="Hi",
            )
        )


def test_cli_notify_email_with_dataset_report_attachment(tmp_path, monkeypatch):
    ops = catalog()["operations"]
    assert isinstance(ops, dict) and "notify.email@1" in ops

    store = LocalDatasetStore(tmp_path)
    ds = store.publish(
        Commit(key="c" * 64, fingerprint="d" * 64),
        [{"customer_id": 1, "total": 99.5}, {"customer_id": 2, "total": 42.0}],
    )
    email_cfg = tmp_path / "email.json"
    email_cfg.write_text(
        json.dumps(
            {
                "reports_smtp": {
                    "provider": "smtp",
                    "host": "smtp.example.invalid",
                    "port": 587,
                    "security": "starttls",
                    "sender": "reports@example.invalid",
                    "allowed_domains": ["example.invalid"],
                }
            }
        )
    )
    monkeypatch.setenv("DAGFOUNDRY_EMAIL_FILE", str(email_cfg))
    base_req = json.loads((EXAMPLES / "extract.json").read_text())
    server = FakeSmtpServer()

    email_req = {
        **base_req,
        "operation": "notify.email@1",
        "context": base_req["context"] | {"task_id": "send_report"},
        "bindings": {"store": "staging", "target": "reports_smtp"},
        "inputs": {"records": {"store": "staging", "manifest": ds.manifest}},
        "arguments": {
            "to": ["finance@example.invalid"],
            "subject": "Daily Revenue Report",
            "text_body": "Please see attached CSV report.",
            "attachment": {"filename": "revenue.csv", "format": "csv"},
        },
    }
    with patch("smtplib.SMTP", return_value=server):
        line = execute(json.dumps(email_req), tmp_path)

    result = json.loads(line.removeprefix("DF_RESULT "))
    assert result["outputs"]["receipt"]["target"] == "reports_smtp"
    assert result["metrics"] == {"recipients": 1, "rows_attached": 2}
    sent = [payload for name, payload in server.events if name == "send_message"]
    assert len(sent) == 1
    from_addr, to_addrs, mime = sent[0]  # type: ignore[misc]
    assert from_addr == "reports@example.invalid"
    assert to_addrs == ["finance@example.invalid"]
    attachments = list(mime.iter_attachments())
    assert len(attachments) == 1 and attachments[0].get_filename() == "revenue.csv"

    # Attachment requested without dataset input fails cleanly
    no_input_req = {
        **email_req,
        "context": base_req["context"] | {"task_id": "bad_attach"},
        "inputs": {},
    }
    with pytest.raises(RuntimeFailure, match="invalid_request"):
        execute(json.dumps(no_input_req), tmp_path)
