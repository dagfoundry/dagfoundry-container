"""MIME message construction and dataset-to-attachment report rendering."""

import csv
import io
import json
from collections.abc import Iterable
from email.message import EmailMessage as StdEmailMessage
from email.utils import make_msgid

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import AttachmentFormat, EmailAttachmentSpec
from .ports import EmailAttachment, EmailMessage

_MIME_TYPES: dict[AttachmentFormat, str] = {
    "csv": "text/csv",
    "json": "application/json",
    "jsonl": "application/x-ndjson",
}


def _check_header_value(value: str) -> str:
    if "\r" in value or "\n" in value:
        raise RuntimeFailure("invalid_request")
    return value


def build_mime_message(message: EmailMessage) -> tuple[StdEmailMessage, str]:
    """Construct a standards-compliant MIME message and return (mime, message_id)."""
    mime = StdEmailMessage()
    message_id = make_msgid()
    mime["Message-ID"] = message_id
    mime["From"] = _check_header_value(message.sender)
    mime["To"] = ", ".join(_check_header_value(addr) for addr in message.to)
    if message.cc:
        mime["Cc"] = ", ".join(_check_header_value(addr) for addr in message.cc)
    if message.reply_to:
        mime["Reply-To"] = _check_header_value(message.reply_to)
    mime["Subject"] = _check_header_value(message.subject)
    for key, val in message.headers.items():
        mime[_check_header_value(key)] = _check_header_value(val)

    if message.text_body is not None and message.html_body is not None:
        mime.set_content(message.text_body)
        mime.add_alternative(message.html_body, subtype="html")
    elif message.html_body is not None:
        mime.set_content(message.html_body, subtype="html")
    elif message.text_body is not None:
        mime.set_content(message.text_body)
    else:
        raise RuntimeFailure("invalid_request")

    for attachment in message.attachments:
        maintype, _, subtype = attachment.mime_type.partition("/")
        if not maintype or not subtype:
            maintype, subtype = "application", "octet-stream"
        mime.add_attachment(
            attachment.content,
            maintype=maintype,
            subtype=subtype,
            filename=_check_header_value(attachment.filename),
        )
    return mime, message_id


def render_dataset_attachment(
    rows: Iterable[Row],
    spec: EmailAttachmentSpec,
) -> tuple[EmailAttachment, int]:
    """Serialize dataset rows into a bounded CSV, JSON, or JSONL attachment."""
    materialized = list(rows)
    count = len(materialized)

    if spec.format == "jsonl":
        buf = bytearray()
        for row in materialized:
            line = (json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")
            if len(buf) + len(line) > spec.max_bytes:
                raise RuntimeFailure("attachment_too_large")
            buf.extend(line)
        content = bytes(buf)
    elif spec.format == "json":
        content = json.dumps(materialized, allow_nan=False, separators=(",", ":")).encode("utf-8")
        if len(content) > spec.max_bytes:
            raise RuntimeFailure("attachment_too_large")
    elif spec.format == "csv":
        text_buf = io.StringIO()
        columns = list(materialized[0].keys()) if materialized else []
        if columns:
            writer = csv.DictWriter(text_buf, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            for row in materialized:
                writer.writerow(row)
                if text_buf.tell() > spec.max_bytes:
                    raise RuntimeFailure("attachment_too_large")
        content = text_buf.getvalue().encode("utf-8")
        if len(content) > spec.max_bytes:
            raise RuntimeFailure("attachment_too_large")
    else:
        raise RuntimeFailure("invalid_request")

    return (
        EmailAttachment(
            filename=spec.filename,
            content=content,
            mime_type=_MIME_TYPES[spec.format],
        ),
        count,
    )
