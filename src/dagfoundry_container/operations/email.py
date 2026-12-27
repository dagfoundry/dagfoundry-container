"""Send an email notification or deliver a dataset report attachment."""

from ..contracts import EmailRequest, Outcome, ReceiptPort, RecordsPort, WriteReceipt
from ..email.builder import render_dataset_attachment
from ..email.ports import EmailAttachment, EmailMessage
from ..errors import RuntimeFailure
from ..runtime import Services


def run(request: EmailRequest, services: Services) -> Outcome:
    transport = services.connectors.email_transport
    if transport is None:
        raise RuntimeFailure("unknown_binding")

    args = request.arguments
    attachments: tuple[EmailAttachment, ...] = ()
    rows_attached = 0

    if args.attachment is not None:
        if not isinstance(request.inputs, RecordsPort):
            raise RuntimeFailure("invalid_request")
        rows = services.store.read(request.inputs.records.manifest)
        attachment, rows_attached = render_dataset_attachment(rows, args.attachment)
        attachments = (attachment,)
    elif isinstance(request.inputs, RecordsPort):
        # Still verify dataset integrity if a records input was supplied.
        for _ in services.store.read(request.inputs.records.manifest):
            rows_attached += 1

    message = EmailMessage(
        sender=transport.sender,
        to=tuple(args.to),
        cc=tuple(args.cc),
        bcc=tuple(args.bcc),
        reply_to=args.reply_to,
        subject=args.subject,
        text_body=args.text_body,
        html_body=args.html_body,
        attachments=attachments,
    )
    delivery = transport.send(message)
    return Outcome(
        outputs=ReceiptPort(
            receipt=WriteReceipt(target=request.bindings.target, key=services.commit.key)
        ),
        metrics={"recipients": delivery.recipients, "rows_attached": rows_attached},
    )
