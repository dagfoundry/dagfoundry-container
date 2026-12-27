"""Driver-free SFTP connection, authentication, and extraction contracts."""

from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..formats.contracts import FileNormalizationConfig
from ..primitives import Contract

EnvName = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
Name = Annotated[str, Field(min_length=1)]
HostKeyPolicy = Literal["strict", "auto_add"]


class SftpPasswordAuth(Contract):
    kind: Literal["password"] = "password"
    username_env: EnvName
    password_env: EnvName


class SftpPrivateKeyAuth(Contract):
    kind: Literal["private_key"] = "private_key"
    username_env: EnvName
    private_key_env: EnvName
    passphrase_env: EnvName | None = None


SftpAuthConfig = Annotated[
    SftpPasswordAuth | SftpPrivateKeyAuth,
    Field(discriminator="kind"),
]


class SftpConnectionConfig(Contract):
    host: Name
    port: int = Field(default=22, ge=1, le=65535)
    base_path: Name = "/"
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    auth: SftpAuthConfig
    known_hosts_path: Name | None = None
    host_key_policy: HostKeyPolicy = "strict"

    @model_validator(mode="after")
    def validate_host_key_policy(self) -> Self:
        if self.host_key_policy == "strict" and self.known_hosts_path is None:
            raise ValueError("Provide 'known_hosts_path' when host_key_policy is 'strict'")
        return self


class SftpSettings(SftpConnectionConfig):
    remote_path: Name
    file: FileNormalizationConfig = Field(default_factory=FileNormalizationConfig)
