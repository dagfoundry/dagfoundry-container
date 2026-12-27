"""Provider-agnostic email message and transport protocols."""

from dataclasses import dataclass, field
from typing import Protocol


@dataclass(frozen=True)
class EmailAttachment:
    filename: str
    content: bytes
    mime_type: str = "application/octet-stream"


@dataclass(frozen=True)
class EmailMessage:
    sender: str
    to: tuple[str, ...]
    subject: str
    text_body: str | None = None
    html_body: str | None = None
    cc: tuple[str, ...] = ()
    bcc: tuple[str, ...] = ()
    reply_to: str | None = None
    attachments: tuple[EmailAttachment, ...] = ()
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def all_recipients(self) -> tuple[str, ...]:
        return (*self.to, *self.cc, *self.bcc)


@dataclass(frozen=True)
class EmailDelivery:
    recipients: int
    message_id: str | None = None


class EmailTransport(Protocol):
    """Deliver an EmailMessage via SMTP or any future email provider."""

    @property
    def sender(self) -> str: ...

    def validate_recipients(self, recipients: tuple[str, ...]) -> None: ...

    def send(self, message: EmailMessage) -> EmailDelivery: ...
