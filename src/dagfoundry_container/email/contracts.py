"""Driver-free email transport, authentication, and notification contracts."""

from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from ..primitives import Contract

EnvName = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
Name = Annotated[str, Field(min_length=1)]
EmailAddress = Annotated[
    str,
    Field(pattern=r"^[^\s@<>\"',;\r\n]+@[^\s@<>\"',;\r\n]+\.[^\s@<>\"',;\r\n]+$"),
]
SafeFilename = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]
SmtpSecurity = Literal["starttls", "ssl", "plain"]
AttachmentFormat = Literal["csv", "json", "jsonl"]


class SmtpNoAuth(Contract):
    kind: Literal["none"] = "none"


class SmtpLoginAuth(Contract):
    kind: Literal["login"] = "login"
    username_env: EnvName
    password_env: EnvName


class SmtpOAuth2Auth(Contract):
    kind: Literal["oauth2"] = "oauth2"
    username_env: EnvName
    token_env: EnvName


SmtpAuthConfig = Annotated[
    SmtpNoAuth | SmtpLoginAuth | SmtpOAuth2Auth,
    Field(discriminator="kind"),
]


class SmtpConfig(Contract):
    provider: Literal["smtp"] = "smtp"
    host: Name
    port: int = Field(default=587, ge=1, le=65535)
    security: SmtpSecurity = "starttls"
    sender: EmailAddress
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    auth: SmtpAuthConfig = Field(default_factory=SmtpNoAuth)
    allowed_domains: list[Name] = Field(default_factory=list, max_length=64)
    allowed_recipients: list[EmailAddress] = Field(default_factory=list, max_length=256)


EmailTransportConfig = Annotated[
    SmtpConfig,
    Field(discriminator="provider"),
]


class EmailAttachmentSpec(Contract):
    filename: SafeFilename
    format: AttachmentFormat = "csv"
    max_bytes: int = Field(default=10 * 1024 * 1024, ge=1, le=25 * 1024 * 1024)


class EmailSpec(Contract):
    to: list[EmailAddress] = Field(min_length=1, max_length=64)
    cc: list[EmailAddress] = Field(default_factory=list, max_length=64)
    bcc: list[EmailAddress] = Field(default_factory=list, max_length=64)
    reply_to: EmailAddress | None = None
    subject: str = Field(min_length=1, max_length=256)
    text_body: str | None = Field(default=None, max_length=65_536)
    html_body: str | None = Field(default=None, max_length=131_072)
    attachment: EmailAttachmentSpec | None = None

    @field_validator("subject")
    @classmethod
    def reject_header_newlines(cls, value: str) -> str:
        if "\r" in value or "\n" in value:
            raise ValueError("Email subject cannot contain newlines")
        return value

    @model_validator(mode="after")
    def require_body(self) -> Self:
        if not self.text_body and not self.html_body:
            raise ValueError("Provide at least one of 'text_body' or 'html_body'")
        return self
