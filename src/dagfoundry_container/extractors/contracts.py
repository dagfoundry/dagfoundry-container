"""Driver-free extractor settings and authentication contracts."""

from typing import Annotated, Literal, Protocol, Self

from pydantic import Field, HttpUrl, JsonValue, field_validator, model_validator

from ..cloud_storage.contracts import (
    AzureAuthConfig,
    AzureBlobStorageConfig,
    CloudStorageConfig,
    DefaultCloudAuth,
    GCSAuthConfig,
    GCSStorageConfig,
    S3AuthConfig,
    S3StorageConfig,
)
from ..contracts import Column, Contract, Identifier
from ..formats.contracts import FileNormalizationConfig
from ..sql.contracts import (
    DatabaseAuthConfig,
    DatabaseBasicAuth,
    DatabaseTokenAuth,
    DatabaseUrlAuth,
)

EnvName = Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")]
Name = Annotated[str, Field(min_length=1)]


def _validate_https_url(url: HttpUrl) -> HttpUrl:
    if url.username or url.password or url.fragment or url.scheme != "https":
        raise ValueError("Expected an HTTPS endpoint without user information or fragment")
    return url


class NoAuth(Contract):
    kind: Literal["none"] = "none"


class BearerAuth(Contract):
    kind: Literal["bearer"] = "bearer"
    token_env: EnvName


class ApiKeyAuth(Contract):
    kind: Literal["api_key"] = "api_key"
    key_env: EnvName
    name: Name
    location: Literal["header", "query"] = "header"
    prefix: Name | None = None


class BasicAuth(Contract):
    kind: Literal["basic"] = "basic"
    username_env: EnvName
    password_env: EnvName


class OAuth2ClientCredentialsAuth(Contract):
    kind: Literal["oauth2_client_credentials"] = "oauth2_client_credentials"
    token_url: HttpUrl
    client_id_env: EnvName
    client_secret_env: EnvName
    scope: Name | None = None
    audience: Name | None = None

    @field_validator("token_url")
    @classmethod
    def validate_token_url(cls, url: HttpUrl) -> HttpUrl:
        return _validate_https_url(url)


HttpAuthConfig = Annotated[
    NoAuth | BearerAuth | ApiKeyAuth | BasicAuth | OAuth2ClientCredentialsAuth,
    Field(discriminator="kind"),
]


class DatabaseSettings(Contract):
    auth: DatabaseAuthConfig | None = None
    url_env: EnvName | None = None
    databases: list[Identifier] = Field(default_factory=list)
    tables: list[Column] = Field(default_factory=list)
    queries: dict[Identifier, Name] = Field(default_factory=dict)
    batch_size: int = Field(default=1000, ge=1, le=100_000)

    @model_validator(mode="after")
    def validate_settings(self) -> Self:
        if (self.auth is None) == (self.url_env is None):
            raise ValueError("Specify exactly one of 'auth' or 'url_env'")
        if not self.tables and not self.queries:
            raise ValueError("Specify at least one allowlisted table or named query")
        return self

    def resolved_auth(self) -> DatabaseAuthConfig:
        if self.auth is not None:
            return self.auth
        assert self.url_env is not None
        return DatabaseUrlAuth(url_env=self.url_env)


class HttpSettings(Contract):
    url: HttpUrl
    auth: HttpAuthConfig = Field(default_factory=NoAuth)
    bearer_token_env: EnvName | None = None
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    max_retries: int = Field(default=0, ge=0, le=10)
    backoff_seconds: float = Field(default=0.5, ge=0.0, le=30.0)
    max_pages: int = Field(default=100, ge=1, le=10_000)
    records_path: list[Name] = Field(default_factory=list)

    @field_validator("url")
    @classmethod
    def validate_endpoint(cls, url: HttpUrl) -> HttpUrl:
        return _validate_https_url(url)

    @model_validator(mode="after")
    def validate_auth(self) -> Self:
        if self.bearer_token_env is not None and not isinstance(self.auth, NoAuth):
            raise ValueError("Cannot specify both 'auth' and 'bearer_token_env'")
        return self

    def resolved_auth(self) -> HttpAuthConfig:
        if self.bearer_token_env is not None:
            return BearerAuth(token_env=self.bearer_token_env)
        return self.auth


class RestSettings(HttpSettings):
    # When enabled, send 1-based page numbers until an empty page.
    page_param: Name | None = None


class GraphQLSettings(HttpSettings):
    query: Name
    variables: dict[str, JsonValue] = Field(default_factory=dict)
    # In cursor mode records_path identifies a connection with nodes and pageInfo.
    cursor_variable: Column | None = None


class ObjectStorageExtractorSettings(Protocol):
    @property
    def object_key(self) -> str: ...

    @property
    def version_id(self) -> str | None: ...

    @property
    def file(self) -> FileNormalizationConfig: ...

    def to_storage_config(self) -> CloudStorageConfig: ...


class S3Settings(Contract):
    bucket: Name
    key: Name
    region: Name | None = None
    endpoint_url: HttpUrl | None = None
    version_id: Name | None = None
    auth: S3AuthConfig = Field(default_factory=DefaultCloudAuth)
    file: FileNormalizationConfig = Field(default_factory=FileNormalizationConfig)

    @field_validator("endpoint_url")
    @classmethod
    def validate_endpoint_url(cls, url: HttpUrl | None) -> HttpUrl | None:
        return _validate_https_url(url) if url is not None else None

    @property
    def object_key(self) -> str:
        return self.key

    def to_storage_config(self) -> S3StorageConfig:
        return S3StorageConfig(
            bucket=self.bucket,
            region=self.region,
            endpoint_url=self.endpoint_url,
            auth=self.auth,
        )


class GCSSettings(Contract):
    bucket: Name
    key: Name
    project: Name | None = None
    version_id: Name | None = None
    auth: GCSAuthConfig = Field(default_factory=DefaultCloudAuth)
    file: FileNormalizationConfig = Field(default_factory=FileNormalizationConfig)

    @property
    def object_key(self) -> str:
        return self.key

    def to_storage_config(self) -> GCSStorageConfig:
        return GCSStorageConfig(
            bucket=self.bucket,
            project=self.project,
            auth=self.auth,
        )


class AzureBlobSettings(Contract):
    account_url: HttpUrl
    container: Name
    blob: Name
    version_id: Name | None = None
    auth: AzureAuthConfig = Field(default_factory=DefaultCloudAuth)
    file: FileNormalizationConfig = Field(default_factory=FileNormalizationConfig)

    @field_validator("account_url")
    @classmethod
    def validate_account_url(cls, url: HttpUrl) -> HttpUrl:
        return _validate_https_url(url)

    @property
    def object_key(self) -> str:
        return self.blob

    def to_storage_config(self) -> AzureBlobStorageConfig:
        return AzureBlobStorageConfig(
            account_url=self.account_url,
            container=self.container,
            auth=self.auth,
        )


__all__ = [
    "ApiKeyAuth",
    "AzureBlobSettings",
    "BasicAuth",
    "BearerAuth",
    "DatabaseAuthConfig",
    "DatabaseBasicAuth",
    "DatabaseSettings",
    "DatabaseTokenAuth",
    "DatabaseUrlAuth",
    "EnvName",
    "GCSSettings",
    "GraphQLSettings",
    "HttpAuthConfig",
    "HttpSettings",
    "Name",
    "NoAuth",
    "OAuth2ClientCredentialsAuth",
    "ObjectStorageExtractorSettings",
    "RestSettings",
    "S3Settings",
]
