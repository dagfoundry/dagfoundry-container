"""Image-owned extractor registrations. Importing the catalog never loads a driver."""

from dataclasses import dataclass

from ..contracts import (
    AzureBlobRequest,
    Contract,
    DatabaseRequest,
    Empty,
    ExtractionRequest,
    GCSRequest,
    GraphQLRequest,
    RestRequest,
    S3Request,
    SftpRequest,
)
from ..sftp.contracts import SftpSettings
from .contracts import (
    AzureBlobSettings,
    DatabaseSettings,
    GCSSettings,
    GraphQLSettings,
    HttpSettings,
    RestSettings,
    S3Settings,
)


@dataclass(frozen=True)
class ExtractorSpec:
    request: type[ExtractionRequest]
    settings: type[Contract]
    factory: str


EXTRACTORS = {
    "database.extract@1": ExtractorSpec(
        DatabaseRequest,
        DatabaseSettings,
        "dagfoundry_container.extractors.database:DatabaseExtractor",
    ),
    "rest.extract@1": ExtractorSpec(
        RestRequest, RestSettings, "dagfoundry_container.extractors.rest:RestApiExtractor"
    ),
    "graphql.extract@1": ExtractorSpec(
        GraphQLRequest, GraphQLSettings, "dagfoundry_container.extractors.graphql:GQLExtractor"
    ),
    "s3.extract@1": ExtractorSpec(
        S3Request, S3Settings, "dagfoundry_container.extractors.s3:S3Extractor"
    ),
    "gcs.extract@1": ExtractorSpec(
        GCSRequest,
        GCSSettings,
        "dagfoundry_container.extractors.object_storage:ObjectStorageExtractor",
    ),
    "azure_blob.extract@1": ExtractorSpec(
        AzureBlobRequest,
        AzureBlobSettings,
        "dagfoundry_container.extractors.object_storage:ObjectStorageExtractor",
    ),
    "sftp.extract@1": ExtractorSpec(
        SftpRequest,
        SftpSettings,
        "dagfoundry_container.extractors.sftp:SftpExtractor",
    ),
}

FIXTURE = ExtractorSpec(
    DatabaseRequest, Empty, "dagfoundry_container.connectors.fixture_source_v1:FixtureExtractor"
)

__all__ = [
    "EXTRACTORS",
    "FIXTURE",
    "AzureBlobSettings",
    "DatabaseSettings",
    "ExtractorSpec",
    "GCSSettings",
    "GraphQLSettings",
    "HttpSettings",
    "RestSettings",
    "S3Settings",
    "SftpSettings",
]
