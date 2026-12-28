"""Composition root. Only the deployment can provide source, store, target, and delivery configs."""

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from pydantic import TypeAdapter

from .cloud_storage.contracts import CloudStorageConfig
from .cloud_storage.dataset_store import ObjectDatasetStore
from .cloud_storage.registry import DefaultObjectStoreFactory
from .contracts import (
    Contract,
    EmailRequest,
    ExtractionRequest,
    JoinInputs,
    LoadRequest,
    RecordsListPort,
    RecordsPort,
    ReportDeliverRequest,
    ReportPort,
    Request,
    TargetBinding,
    TrackingRequest,
)
from .dispatch import resolve
from .email.contracts import EmailTransportConfig
from .email.ports import EmailTransport
from .email.registry import DefaultEmailTransportFactory
from .errors import RuntimeFailure
from .extractors.registry import EXTRACTORS, FIXTURE, ExtractorSpec
from .extractors.secrets import (
    CompositeSecretResolver,
    EnvSecretResolver,
    FileSecretResolver,
    SecretResolver,
)
from .ports import DatasetStore, Extractor, Target
from .reporting.contracts import ReportDeliveryConfig
from .reporting.delivery import DefaultReportDelivererFactory
from .reporting.ports import ReportDeliverer
from .reporting.store import LocalReportStore, ObjectReportStore, ReportStore
from .runtime import Services, commit_for
from .sql.contracts import SqlTargetConfig
from .storage import LocalDatasetStore
from .tracking.ports import TrackingRecorder

_TARGETS = {"warehouse_write": "dagfoundry_container.connectors.fixture_target_v1:create"}
_EMAIL_CONFIG_ADAPTER: TypeAdapter[EmailTransportConfig] = TypeAdapter(EmailTransportConfig)
_STORAGE_CONFIG_ADAPTER: TypeAdapter[CloudStorageConfig] = TypeAdapter(CloudStorageConfig)
_DELIVERY_CONFIG_ADAPTER: TypeAdapter[ReportDeliveryConfig] = TypeAdapter(ReportDeliveryConfig)


def _secrets() -> SecretResolver:
    secrets_dir = os.environ.get("DAGFOUNDRY_SECRETS_DIR")
    if secrets_dir:
        return CompositeSecretResolver((FileSecretResolver(Path(secrets_dir)), EnvSecretResolver()))
    return EnvSecretResolver()


def _load_json_entry(env_var: str, alias: str) -> dict[str, object] | None:
    path = os.environ.get(env_var)
    if path is None:
        return None
    try:
        entries = json.loads(Path(path).read_bytes())
        if not isinstance(entries, dict):
            raise RuntimeFailure("invalid_source_config")
        raw = entries.get(alias)
        if raw is None:
            raise RuntimeFailure("unknown_binding")
        if not isinstance(raw, dict):
            raise RuntimeFailure("invalid_source_config")
        return dict(raw)
    except (OSError, ValueError, RecursionError) as exc:
        raise RuntimeFailure("invalid_source_config") from exc


def _stores(
    alias: str,
    root: Path,
    secrets: SecretResolver,
) -> tuple[DatasetStore, ReportStore]:
    raw = _load_json_entry("DAGFOUNDRY_STORE_FILE", alias)
    if raw is None:
        if alias != "staging":
            raise RuntimeFailure("unknown_binding")
        return LocalDatasetStore(root), LocalReportStore(root)

    prefix_raw = raw.pop("prefix", "")
    if not isinstance(prefix_raw, str):
        raise RuntimeFailure("invalid_source_config")
    try:
        storage_cfg = _STORAGE_CONFIG_ADAPTER.validate_python(raw)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc
    obj_store = DefaultObjectStoreFactory().create(storage_cfg, secrets)
    return (
        ObjectDatasetStore(obj_store, prefix=prefix_raw),
        ObjectReportStore(obj_store, prefix=prefix_raw),
    )


def _source(request: ExtractionRequest) -> tuple[ExtractorSpec, Contract]:
    alias = request.bindings.source
    raw = _load_json_entry("DAGFOUNDRY_SOURCES_FILE", alias)
    if raw is None:
        if alias == "customers_read" and isinstance(request, FIXTURE.request):
            return FIXTURE, FIXTURE.settings.model_validate({})
        raise RuntimeFailure("unknown_binding")

    if raw.pop("operation", None) != request.operation:
        raise RuntimeFailure("unknown_binding")
    spec = EXTRACTORS[request.operation]
    try:
        return spec, spec.settings.model_validate(raw)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc


def _sql_target(
    request: LoadRequest,
    secrets: SecretResolver,
) -> tuple[Target | None, Contract | None]:
    alias = request.bindings.target
    raw = _load_json_entry("DAGFOUNDRY_TARGETS_FILE", alias)
    if raw is None:
        if alias not in _TARGETS:
            raise RuntimeFailure("unknown_binding")
        return None, None
    try:
        config = SqlTargetConfig.model_validate(raw)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc
    target_cls = resolve("dagfoundry_container.sql.target:SqlTarget")
    return cast(Target, target_cls(config, secrets)), config


def _email_transport(
    request: EmailRequest,
    secrets: SecretResolver,
) -> tuple[EmailTransport, EmailTransportConfig]:
    raw = _load_json_entry("DAGFOUNDRY_EMAIL_FILE", request.bindings.target)
    if raw is None:
        raise RuntimeFailure("unknown_binding")
    try:
        config = _EMAIL_CONFIG_ADAPTER.validate_python(raw)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc
    return DefaultEmailTransportFactory().create(config, secrets), config


def _report_deliverer(
    request: ReportDeliverRequest,
    secrets: SecretResolver,
) -> tuple[ReportDeliverer, ReportDeliveryConfig]:
    raw = _load_json_entry("DAGFOUNDRY_DELIVERY_FILE", request.bindings.target)
    if raw is None:
        raise RuntimeFailure("unknown_binding")
    try:
        config = _DELIVERY_CONFIG_ADAPTER.validate_python(raw)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc
    return DefaultReportDelivererFactory().create(config, secrets), config


def _tracking_recorder(
    request: TrackingRequest,
    root: Path,
    secrets: SecretResolver,
) -> tuple[TrackingRecorder, SqlTargetConfig | None]:
    alias = request.bindings.target
    raw = _load_json_entry("DAGFOUNDRY_TARGETS_FILE", alias)
    recorder_cls = resolve("dagfoundry_container.tracking.store:SqlTrackingRecorder")
    if raw is None:
        if alias != "tracking_write":
            raise RuntimeFailure("unknown_binding")
        create_engine = resolve("sqlalchemy:create_engine")
        root.mkdir(parents=True, exist_ok=True)
        engine = create_engine(f"sqlite:///{(root / 'tracking.sqlite3').as_posix()}")
        return cast(TrackingRecorder, recorder_cls(engine)), None
    try:
        config = SqlTargetConfig.model_validate(raw)
    except ValueError as exc:
        raise RuntimeFailure("invalid_source_config") from exc
    factory_cls = resolve("dagfoundry_container.sql.engine:DefaultSqlEngineFactory")
    engine = factory_cls().create(
        config.resolved_auth(), secrets, database=request.arguments.database
    )
    return cast(TrackingRecorder, recorder_cls(engine)), config


@dataclass(frozen=True)
class LocalConnectors:
    root: Path
    extractor: Extractor | None
    email_transport: EmailTransport | None = None
    report_deliverer: ReportDeliverer | None = None
    configured_target: Target | None = None
    tracking_recorder: TrackingRecorder | None = None

    def target(self, alias: str) -> Target:
        if self.configured_target is not None:
            return self.configured_target
        return cast(Target, resolve(_TARGETS[alias])(self.root))


def local_services(request: Request, root: Path) -> Services:
    bindings = request.bindings
    if (
        (isinstance(request.inputs, RecordsPort) and request.inputs.records.store != bindings.store)
        or (
            isinstance(request.inputs, RecordsListPort)
            and any(ref.store != bindings.store for ref in request.inputs.datasets)
        )
        or (
            isinstance(request.inputs, JoinInputs)
            and (
                request.inputs.left.store != bindings.store
                or request.inputs.right.store != bindings.store
            )
        )
        or (
            isinstance(request.inputs, ReportPort) and request.inputs.report.store != bindings.store
        )
    ):
        raise RuntimeFailure("unknown_binding")

    secrets = _secrets()
    dataset_store, report_store = _stores(bindings.store, root, secrets)

    extractor = None
    email_transport = None
    report_deliverer = None
    configured_target = None
    tracking_recorder = None
    commit = commit_for(request)

    if isinstance(request, ExtractionRequest):
        spec, settings = _source(request)
        if spec is FIXTURE:
            extractor = resolve(spec.factory)(settings, request.arguments)
        else:
            extractor = resolve(spec.factory)(settings, request.arguments, secrets=secrets)
            commit = commit_for(request, settings)
    elif isinstance(request, LoadRequest):
        configured_target, target_cfg = _sql_target(request, secrets)
        if target_cfg is not None:
            commit = commit_for(request, target_cfg)
    elif isinstance(request, EmailRequest):
        email_transport, email_cfg = _email_transport(request, secrets)
        commit = commit_for(request, email_cfg)
    elif isinstance(request, ReportDeliverRequest):
        report_deliverer, delivery_cfg = _report_deliverer(request, secrets)
        commit = commit_for(request, delivery_cfg)
    elif isinstance(request, TrackingRequest):
        tracking_recorder, tracking_cfg = _tracking_recorder(request, root, secrets)
        if tracking_cfg is not None:
            commit = commit_for(request, tracking_cfg)
    elif isinstance(bindings, TargetBinding) and bindings.target not in _TARGETS:
        raise RuntimeFailure("unknown_binding")

    return Services(
        dataset_store,
        LocalConnectors(
            root,
            extractor,
            email_transport,
            report_deliverer,
            configured_target,
            tracking_recorder,
        ),
        commit,
        report_store,
    )
