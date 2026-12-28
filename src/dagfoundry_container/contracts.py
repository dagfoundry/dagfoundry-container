"""Protocol v1. Models are also the source of the published JSON schemas."""

from typing import Literal

from pydantic import Field

from .email.contracts import EmailSpec
from .filtering.contracts import FilterSpec
from .normalization.contracts import Normalization
from .ports import WriteMode
from .primitives import Column, Contract, Count, Identifier, Version
from .reporting.contracts import ReportDeliverSpec, ReportSpec
from .sql.contracts import DatabaseExtractArgs
from .sql.procedures.contracts import ProcedureArgs, ProcedureResultArgs
from .tracking.contracts import TrackingSpec
from .transforms.contracts import AggregateSpec, JoinSpec
from .validation.contracts import NotNull, Validation


class Context(Contract):
    environment: Identifier
    release: Identifier
    dag_id: Identifier
    run_id: Identifier
    task_id: Identifier
    map_index: int = Field(ge=-1)
    try_number: int = Field(ge=1)
    attempt_id: Identifier


class Records(Contract):
    store: Identifier
    manifest: str = Field(pattern=r"^datasets/[0-9a-f]{64}/manifest\.json$")


class RecordsPort(Contract):
    records: Records


class ResultSets(Records):
    """Every result of a procedure. Its own type, so that a report cannot take it as rows."""


class ResultSetsPort(RecordsPort):
    records: ResultSets


class RecordsListPort(Contract):
    datasets: list[Records] = Field(min_length=1, max_length=64)


class JoinInputs(Contract):
    left: Records
    right: Records


class ReportRef(Contract):
    store: Identifier
    manifest: str = Field(pattern=r"^reports/[0-9a-f]{64}/manifest\.json$")


class ReportPort(Contract):
    report: ReportRef


class WriteReceipt(Contract):
    target: Identifier
    key: str = Field(pattern=r"^[0-9a-f]{64}$")


class ReceiptPort(Contract):
    receipt: WriteReceipt


class StoreBinding(Contract):
    store: Identifier


class SourceBinding(StoreBinding):
    source: Identifier


class TargetBinding(StoreBinding):
    target: Identifier


class Table(Contract):
    table: Identifier


class LoadSpec(Table):
    mode: WriteMode = "append"
    database: Identifier | None = None


class AppendSpec(Contract):
    schema_mode: Literal["strict", "union"] = "strict"
    source_column: Column | None = None
    source_labels: list[str] | None = Field(default=None, min_length=1, max_length=64)


class Projection(Contract):
    columns: list[Column] = Field(min_length=1, max_length=256)


class Empty(Contract):
    pass


class Request(Contract):
    protocol: Version
    operation: str
    context: Context
    bindings: StoreBinding
    arguments: Contract
    inputs: Contract


class ExtractionRequest(Request):
    bindings: SourceBinding
    inputs: Empty


class DatabaseRequest(ExtractionRequest):
    operation: Literal["database.extract@1"]
    arguments: DatabaseExtractArgs


class RestRequest(ExtractionRequest):
    operation: Literal["rest.extract@1"]
    arguments: Empty


class GraphQLRequest(ExtractionRequest):
    operation: Literal["graphql.extract@1"]
    arguments: Empty


class S3Request(ExtractionRequest):
    operation: Literal["s3.extract@1"]
    arguments: Empty


class GCSRequest(ExtractionRequest):
    operation: Literal["gcs.extract@1"]
    arguments: Empty


class AzureBlobRequest(ExtractionRequest):
    operation: Literal["azure_blob.extract@1"]
    arguments: Empty


class SftpRequest(ExtractionRequest):
    operation: Literal["sftp.extract@1"]
    arguments: Empty


class ProcedureRequest(ExtractionRequest):
    operation: Literal["procedure.extract@1"]
    arguments: ProcedureArgs


class ProcedureResultRequest(Request):
    operation: Literal["procedure.result@1"]
    inputs: ResultSetsPort
    arguments: ProcedureResultArgs


class ValidateRequest(Request):
    operation: Literal["quality.validate@1"]
    inputs: RecordsPort
    arguments: Validation


class ProjectRequest(Request):
    operation: Literal["transform.project@1"]
    inputs: RecordsPort
    arguments: Projection


class NormalizeRequest(Request):
    operation: Literal["transform.normalize@1"]
    inputs: RecordsPort
    arguments: Normalization


class FilterRequest(Request):
    operation: Literal["transform.filter@1"]
    inputs: RecordsPort
    arguments: FilterSpec


class AppendRequest(Request):
    operation: Literal["transform.append@1"]
    inputs: RecordsListPort
    arguments: AppendSpec = Field(default_factory=AppendSpec)


class JoinRequest(Request):
    operation: Literal["transform.join@1"]
    inputs: JoinInputs
    arguments: JoinSpec


class AggregateRequest(Request):
    operation: Literal["transform.aggregate@1"]
    inputs: RecordsPort
    arguments: AggregateSpec


class LoadRequest(Request):
    operation: Literal["warehouse.load@1"]
    bindings: TargetBinding
    inputs: RecordsPort
    arguments: LoadSpec


class EmailRequest(Request):
    operation: Literal["notify.email@1"]
    bindings: TargetBinding
    inputs: RecordsPort | Empty = Field(default_factory=Empty)
    arguments: EmailSpec


class ReportRequest(Request):
    operation: Literal["report.generate@1"]
    inputs: RecordsPort
    arguments: ReportSpec


class ReportDeliverRequest(Request):
    operation: Literal["report.deliver@1"]
    bindings: TargetBinding
    inputs: ReportPort
    arguments: ReportDeliverSpec = Field(default_factory=ReportDeliverSpec)


class TrackingRequest(Request):
    operation: Literal["tracking.record@1"]
    bindings: TargetBinding
    inputs: Empty = Field(default_factory=Empty)
    arguments: TrackingSpec


class Outcome(Contract):
    outputs: RecordsPort | ResultSetsPort | ReceiptPort | ReportPort
    metrics: dict[Column, Count]


class Result(Outcome):
    protocol: Version
    operation: str
    attempt_id: Identifier


__all__ = [
    "AggregateRequest",
    "AggregateSpec",
    "AppendRequest",
    "AppendSpec",
    "AzureBlobRequest",
    "Column",
    "Context",
    "Contract",
    "Count",
    "DatabaseExtractArgs",
    "DatabaseRequest",
    "EmailRequest",
    "EmailSpec",
    "Empty",
    "ExtractionRequest",
    "FilterRequest",
    "FilterSpec",
    "GCSRequest",
    "GraphQLRequest",
    "Identifier",
    "JoinInputs",
    "JoinRequest",
    "JoinSpec",
    "LoadRequest",
    "LoadSpec",
    "Normalization",
    "NormalizeRequest",
    "NotNull",
    "Outcome",
    "ProcedureArgs",
    "ProcedureRequest",
    "ProcedureResultArgs",
    "ProcedureResultRequest",
    "ProjectRequest",
    "Projection",
    "ReceiptPort",
    "Records",
    "RecordsListPort",
    "RecordsPort",
    "ReportDeliverRequest",
    "ReportDeliverSpec",
    "ReportPort",
    "ReportRef",
    "ReportRequest",
    "ReportSpec",
    "Request",
    "RestRequest",
    "Result",
    "ResultSets",
    "ResultSetsPort",
    "S3Request",
    "SftpRequest",
    "SourceBinding",
    "StoreBinding",
    "Table",
    "TargetBinding",
    "TrackingRequest",
    "TrackingSpec",
    "ValidateRequest",
    "Validation",
    "Version",
    "WriteMode",
    "WriteReceipt",
]
