"""SMTP email transport supporting STARTTLS, SSL, plain, login, and XOAUTH2 auth."""

import base64
import smtplib
import ssl
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ...errors import RuntimeFailure
from ...extractors.secrets import SecretResolver
from ..builder import build_mime_message
from ..contracts import (
    SmtpAuthConfig,
    SmtpConfig,
    SmtpLoginAuth,
    SmtpNoAuth,
    SmtpOAuth2Auth,
)
from ..ports import EmailDelivery, EmailMessage

SmtpClientFactory = Callable[[SmtpConfig], Any]


def _default_smtp_factory(config: SmtpConfig) -> Any:
    context = ssl.create_default_context()
    if config.security == "ssl":
        return smtplib.SMTP_SSL(
            config.host,
            config.port,
            timeout=config.timeout_seconds,
            context=context,
        )
    return smtplib.SMTP(config.host, config.port, timeout=config.timeout_seconds)


def _xoauth2_token(username: str, token: str) -> str:
    raw = f"user={username}\x01auth=Bearer {token}\x01\x01".encode()
    return base64.b64encode(raw).decode("ascii")


def _authenticate(server: Any, auth: SmtpAuthConfig, secrets: SecretResolver) -> None:
    if isinstance(auth, SmtpNoAuth):
        return
    if isinstance(auth, SmtpLoginAuth):
        server.login(secrets.get(auth.username_env), secrets.get(auth.password_env))
        return
    if isinstance(auth, SmtpOAuth2Auth):
        username = secrets.get(auth.username_env)
        token = secrets.get(auth.token_env)
        code, _ = server.docmd("AUTH", f"XOAUTH2 {_xoauth2_token(username, token)}")
        if code != 235:
            raise RuntimeFailure("email_send_failed")
        return
    raise RuntimeFailure("invalid_source_config")


@dataclass(frozen=True)
class SmtpEmailTransport:
    config: SmtpConfig
    secrets: SecretResolver
    smtp_factory: SmtpClientFactory = _default_smtp_factory

    @property
    def sender(self) -> str:
        return self.config.sender

    def validate_recipients(self, recipients: tuple[str, ...]) -> None:
        allowed_emails = {addr.lower() for addr in self.config.allowed_recipients}
        allowed_domains = {domain.lower().lstrip("@") for domain in self.config.allowed_domains}
        if not allowed_emails and not allowed_domains:
            return
        for recipient in recipients:
            lowered = recipient.lower()
            domain = lowered.rpartition("@")[2]
            if lowered not in allowed_emails and domain not in allowed_domains:
                raise RuntimeFailure("forbidden_recipient")

    def send(self, message: EmailMessage) -> EmailDelivery:
        recipients = message.all_recipients
        self.validate_recipients(recipients)
        mime, message_id = build_mime_message(message)
        try:
            with self.smtp_factory(self.config) as server:
                if self.config.security == "starttls":
                    server.ehlo()
                    server.starttls(context=ssl.create_default_context())
                    server.ehlo()
                _authenticate(server, self.config.auth, self.secrets)
                server.send_message(mime, from_addr=message.sender, to_addrs=list(recipients))
        except RuntimeFailure:
            raise
        except (smtplib.SMTPException, OSError) as exc:
            raise RuntimeFailure("email_send_failed") from exc
        return EmailDelivery(recipients=len(recipients), message_id=message_id)


def create(config: SmtpConfig, secrets: SecretResolver) -> SmtpEmailTransport:
    return SmtpEmailTransport(config=config, secrets=secrets)
