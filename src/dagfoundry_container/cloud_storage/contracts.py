"""Driver-free cloud storage configuration and authentication contracts."""

from typing import Annotated, Literal

from pydantic import Field, HttpUrl, field_validator

from ..contracts import Contract

EnvName = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
Name = Annotated[str, Field(min_length=1)]


def _validate_https_url(url: HttpUrl) -> HttpUrl:
    if url.username or url.password or url.fragment or url.scheme != "https":
        raise ValueError("Expected an HTTPS endpoint without user information or fragment")
    return url


class DefaultCloudAuth(Contract):
    """Use the provider's ambient credentials (IAM role, ADC, Managed Identity, etc.)."""

    kind: Literal["default"] = "default"


class AwsStaticKeyAuth(Contract):
    kind: Literal["static_key"] = "static_key"
    access_key_id_env: EnvName
    secret_access_key_env: EnvName
    session_token_env: EnvName | None = None


S3AuthConfig = Annotated[
    DefaultCloudAuth | AwsStaticKeyAuth,
    Field(discriminator="kind"),
]


class GcsServiceAccountAuth(Contract):
    kind: Literal["service_account_json"] = "service_account_json"
    credentials_json_env: EnvName


GCSAuthConfig = Annotated[
    DefaultCloudAuth | GcsServiceAccountAuth,
    Field(discriminator="kind"),
]


class AzureConnectionStringAuth(Contract):
    kind: Literal["connection_string"] = "connection_string"
    connection_string_env: EnvName


class AzureSasTokenAuth(Contract):
    kind: Literal["sas_token"] = "sas_token"
    sas_token_env: EnvName


class AzureAccountKeyAuth(Contract):
    kind: Literal["account_key"] = "account_key"
    account_key_env: EnvName


AzureAuthConfig = Annotated[
    DefaultCloudAuth | AzureConnectionStringAuth | AzureSasTokenAuth | AzureAccountKeyAuth,
    Field(discriminator="kind"),
]


class S3StorageConfig(Contract):
    provider: Literal["s3"] = "s3"
    bucket: Name
    region: Name | None = None
    endpoint_url: HttpUrl | None = None
    auth: S3AuthConfig = Field(default_factory=DefaultCloudAuth)

    @field_validator("endpoint_url")
    @classmethod
    def validate_endpoint_url(cls, url: HttpUrl | None) -> HttpUrl | None:
        return _validate_https_url(url) if url is not None else None


class GCSStorageConfig(Contract):
    provider: Literal["gcs"] = "gcs"
    bucket: Name
    project: Name | None = None
    auth: GCSAuthConfig = Field(default_factory=DefaultCloudAuth)


class AzureBlobStorageConfig(Contract):
    provider: Literal["azure_blob"] = "azure_blob"
    account_url: HttpUrl
    container: Name
    auth: AzureAuthConfig = Field(default_factory=DefaultCloudAuth)

    @field_validator("account_url")
    @classmethod
    def validate_account_url(cls, url: HttpUrl) -> HttpUrl:
        return _validate_https_url(url)


CloudStorageConfig = Annotated[
    S3StorageConfig | GCSStorageConfig | AzureBlobStorageConfig,
    Field(discriminator="provider"),
]
