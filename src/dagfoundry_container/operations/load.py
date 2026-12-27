"""Delegate the write and its replay guarantees to the target."""

from ..contracts import LoadRequest, Outcome, ReceiptPort, WriteReceipt
from ..runtime import Services


def run(request: LoadRequest, services: Services) -> Outcome:
    alias = request.bindings.target
    target = services.connectors.target(alias)
    rows = services.store.read(request.inputs.records.manifest)
    receipt = target.write(
        request.arguments.table,
        services.commit,
        rows,
        mode=request.arguments.mode,
        database=request.arguments.database,
    )
    return Outcome(
        outputs=ReceiptPort(receipt=WriteReceipt(target=alias, key=receipt.key)),
        metrics={"batch_rows": receipt.rows, "rows_written": 0 if receipt.reused else receipt.rows},
    )
