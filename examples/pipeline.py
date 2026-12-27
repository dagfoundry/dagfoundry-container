"""Run the same demo through isolated Python processes or Docker containers."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", help="Use docker run instead of local Python")
    parser.add_argument("--volume", default="dagfoundry-pilot")
    parser.add_argument("--data-dir", type=Path, default=Path(".data"))
    parser.add_argument("--run-id", default="demo-001")
    parser.add_argument("--invalid", action="store_true", help="Include a null customer ID")
    parser.add_argument("--project", action="store_true", help="Keep only customer_id and name")
    args = parser.parse_args()

    command = [sys.executable, "-m", "dagfoundry_container", "run"]
    if args.image:
        command = [
            "docker",
            "run",
            "--rm",
            "--env",
            "DAGFOUNDRY_REQUEST",
            "--mount",
            f"type=volume,source={args.volume},target=/data",
            args.image,
            "run",
        ]

    def task(task_id, operation, arguments, *, inputs=None, bindings=None, attempt=1):
        request = {
            "protocol": 1,
            "operation": operation,
            "context": {
                "environment": "pilot",
                "release": "fixture-release-001",
                "dag_id": "customer_ingestion",
                "run_id": args.run_id,
                "task_id": task_id,
                "map_index": -1,
                "try_number": attempt,
                "attempt_id": uuid4().hex,
            },
            "bindings": {"store": "staging", **(bindings or {})},
            "arguments": arguments,
            "inputs": inputs or {},
        }
        env = {
            **os.environ,
            "DAGFOUNDRY_REQUEST": json.dumps(request),
            "DAGFOUNDRY_DATA_DIR": str(args.data_dir.resolve()),
        }
        proc = subprocess.run(command, check=False, env=env, stdout=subprocess.PIPE, text=True)
        if proc.returncode:
            raise SystemExit(proc.returncode)
        lines = proc.stdout.splitlines()
        if not lines or not lines[-1].startswith("DF_RESULT "):
            raise SystemExit("Missing result")
        result = json.loads(lines[-1].removeprefix("DF_RESULT "))
        if (
            result["protocol"] != 1
            or result["operation"] != operation
            or result["attempt_id"] != request["context"]["attempt_id"]
        ):
            raise SystemExit("Mismatched result")
        print(task_id, attempt, result["metrics"], flush=True)
        return result["outputs"]

    table = "customers_invalid" if args.invalid else "customers"
    records = task(
        "extract", "database.extract@1", {"table": table}, bindings={"source": "customers_read"}
    )
    if args.project:
        records = task(
            "project", "transform.project@1", {"columns": ["customer_id", "name"]}, inputs=records
        )
    checked = task(
        "validate",
        "quality.validate@1",
        {"checks": [{"kind": "not_null", "column": "customer_id"}]},
        inputs=records,
    )
    receipts = [
        task(
            "load",
            "warehouse.load@1",
            {"table": "dim_customers"},
            inputs=checked,
            bindings={"target": "warehouse_write"},
            attempt=attempt,
        )["receipt"]
        for attempt in (1, 2)
    ]
    if receipts[0] != receipts[1]:
        raise SystemExit("Retry produced a different receipt")
    print("Retry recovered the original receipt:", receipts[0]["key"])


if __name__ == "__main__":
    main()
