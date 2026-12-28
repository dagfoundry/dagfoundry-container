"""Make a PDF report inside the full image. CI pipes this file to the image's Python."""

import json
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any


def run(
    root: str, operation: str, arguments: dict[str, Any], inputs: Any, bindings: dict[str, str]
) -> Any:
    request = {
        "protocol": 1,
        "operation": operation,
        "context": {
            "environment": "ci",
            "release": "ci",
            "dag_id": "pdf_report",
            "run_id": "run-1",
            "task_id": operation.partition("@")[0],
            "map_index": -1,
            "try_number": 1,
            "attempt_id": "attempt-1",
        },
        "bindings": {"store": "staging", **bindings},
        "arguments": arguments,
        "inputs": inputs,
    }
    env = {**os.environ, "DAGFOUNDRY_REQUEST": json.dumps(request), "DAGFOUNDRY_DATA_DIR": root}
    process = subprocess.run(
        ["dagfoundry-container", "run"], check=False, env=env, capture_output=True, text=True
    )
    if process.returncode or process.stderr:
        raise SystemExit(f"{operation} exited with {process.returncode}: {process.stderr}")
    return json.loads(process.stdout.removeprefix("DF_RESULT "))["outputs"]


with TemporaryDirectory() as root:
    records = run(
        root, "database.extract@1", {"table": "customers"}, {}, {"source": "customers_read"}
    )
    columns = [{"source": "name", "header": "Name"}]
    arguments = {"filename": "customers.pdf", "columns": columns, "format": {"kind": "pdf"}}
    run(root, "report.generate@1", arguments, records, {})
    (pdf,) = Path(root).rglob("*.pdf")
    if not pdf.read_bytes().startswith(b"%PDF-"):
        raise SystemExit("The report is not a PDF file.")
    print(f"{pdf.name}: {pdf.stat().st_size} bytes")
