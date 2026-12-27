"""Select columns without materializing a dataset in memory."""

from collections.abc import Iterator

from ..contracts import Outcome, ProjectRequest, Records, RecordsPort
from ..errors import RuntimeFailure
from ..ports import Row
from ..runtime import Services


def run(request: ProjectRequest, services: Services) -> Outcome:
    columns = request.arguments.columns
    if len(set(columns)) != len(columns):
        raise RuntimeFailure("duplicate_column")

    def projected() -> Iterator[Row]:
        for row in services.store.read(request.inputs.records.manifest):
            try:
                yield {column: row[column] for column in columns}
            except KeyError as exc:
                raise RuntimeFailure("missing_column") from exc

    dataset = services.store.publish(services.commit, projected())
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
