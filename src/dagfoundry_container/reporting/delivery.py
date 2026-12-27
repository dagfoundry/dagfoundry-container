"""Pluggable report delivery strategies for cloud storage, SFTP, and email."""

import posixpath
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from ..cloud_storage.registry import DefaultObjectStoreFactory, ObjectStoreFactory
from ..email.ports import EmailAttachment, EmailMessage
from ..email.registry import DefaultEmailTransportFactory, EmailTransportFactory
from ..errors import RuntimeFailure
from ..extractors.secrets import SecretResolver
from ..sftp.client import create as create_sftp_client
from .contracts import (
    CloudStorageDeliveryConfig,
    EmailDeliveryConfig,
    ReportDeliverSpec,
    ReportDeliveryConfig,
    SftpDeliveryConfig,
)
from .ports import ReportArtifact, ReportDeliverer


def _safe_relative_path(raw: str) -> str:
    cleaned = raw.lstrip("/")
    normalized = posixpath.normpath(cleaned)
    if normalized in ("", ".") or normalized.startswith(".."):
        raise RuntimeFailure("invalid_request")
    return normalized


@dataclass(frozen=True)
class CloudStorageReportDeliverer:
    config: CloudStorageDeliveryConfig
    secrets: SecretResolver
    stores: ObjectStoreFactory = field(default_factory=DefaultObjectStoreFactory)

    def deliver(self, artifact: ReportArtifact, spec: ReportDeliverSpec) -> bool:
        rel = _safe_relative_path(spec.path or artifact.filename)
        prefix = self.config.prefix.strip("/")
        key = f"{prefix}/{rel}" if prefix else rel
        store = self.stores.create(self.config.storage, self.secrets)
        return store.save(
            key,
            artifact.content,
            content_type=artifact.mime_type,
            overwrite=spec.overwrite,
        )


@dataclass(frozen=True)
class SftpReportDeliverer:
    config: SftpDeliveryConfig
    secrets: SecretResolver

    def deliver(self, artifact: ReportArtifact, spec: ReportDeliverSpec) -> bool:
        rel = _safe_relative_path(spec.path or artifact.filename)
        directory = self.config.directory.strip("/")
        remote_path = f"{directory}/{rel}" if directory else rel
        client = create_sftp_client(self.config.connection, self.secrets)
        return client.save(remote_path, artifact.content, overwrite=spec.overwrite)


@dataclass(frozen=True)
class EmailReportDeliverer:
    config: EmailDeliveryConfig
    secrets: SecretResolver
    transports: EmailTransportFactory = field(default_factory=DefaultEmailTransportFactory)

    def deliver(self, artifact: ReportArtifact, spec: ReportDeliverSpec) -> bool:
        if spec.email is None:
            raise RuntimeFailure("invalid_request")
        transport = self.transports.create(self.config.transport, self.secrets)
        attachment = EmailAttachment(
            filename=artifact.filename,
            content=artifact.content,
            mime_type=artifact.mime_type,
        )
        email_args = spec.email
        transport.send(
            EmailMessage(
                sender=transport.sender,
                to=tuple(email_args.to),
                cc=tuple(email_args.cc),
                bcc=tuple(email_args.bcc),
                reply_to=email_args.reply_to,
                subject=email_args.subject,
                text_body=email_args.text_body,
                html_body=email_args.html_body,
                attachments=(attachment,),
            )
        )
        return True


DelivererBuilder = Callable[[Any, SecretResolver], ReportDeliverer]


def _default_builders() -> dict[type[Any], DelivererBuilder]:
    return {
        CloudStorageDeliveryConfig: lambda cfg, secrets: CloudStorageReportDeliverer(cfg, secrets),
        SftpDeliveryConfig: lambda cfg, secrets: SftpReportDeliverer(cfg, secrets),
        EmailDeliveryConfig: lambda cfg, secrets: EmailReportDeliverer(cfg, secrets),
    }


@dataclass(frozen=True)
class DefaultReportDelivererFactory:
    builders: dict[type[Any], DelivererBuilder] = field(default_factory=_default_builders)

    def create(
        self,
        config: ReportDeliveryConfig,
        secrets: SecretResolver,
    ) -> ReportDeliverer:
        builder = self.builders.get(type(config))
        if builder is None:
            raise RuntimeFailure("invalid_source_config")
        return builder(config, secrets)
