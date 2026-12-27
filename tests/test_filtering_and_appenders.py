"""Tests for transform.filter@1, column appenders, transform.append@1, and load write modes."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.filtering.contracts import (
    CompareCondition,
    FilterSpec,
    InCondition,
    NullCondition,
    TextCondition,
)
from dagfoundry_container.filtering.predicates import FilterEngine
from dagfoundry_container.normalization.contracts import (
    AddConstantRule,
    CoalesceRule,
    ComputeRule,
    ConcatRule,
)
from dagfoundry_container.normalization.pipeline import NormalizationPipeline
from dagfoundry_container.ports import Commit
from dagfoundry_container.storage import LocalDatasetStore

EXAMPLES = Path(__file__).parents[1] / "examples"


def test_filter_engine_all_condition_types():
    rows = [
        {"id": 1, "region": "US", "amount": 150.0, "email": "alice@corp.com", "vip": True},
        {"id": 2, "region": "EU", "amount": 50.0, "email": "BOB@CORP.COM", "vip": False},
        {"id": 3, "region": "APAC", "amount": None, "email": None, "vip": None},
    ]
    engine = FilterEngine()

    high_us = FilterSpec(
        match="all",
        conditions=[
            CompareCondition(kind="compare", column="amount", op="gte", value=100),
            InCondition(kind="in", column="region", values=["US", "EU"]),
            TextCondition(kind="text", column="email", op="ends_with", value="@corp.com"),
        ],
    )
    assert [r["id"] for r in engine.apply(rows, high_us)] == [1]

    any_match = FilterSpec(
        match="any",
        conditions=[
            NullCondition(kind="is_null", column="email"),
            TextCondition(
                kind="text", column="email", op="contains", value="bob", case_sensitive=False
            ),
        ],
    )
    assert [r["id"] for r in engine.apply(rows, any_match)] == [2, 3]

    # Negated filter & strict bool vs int equality
    non_vip_or_null = FilterSpec(
        conditions=[CompareCondition(kind="compare", column="vip", op="eq", value=True)],
        negate=True,
    )
    assert [r["id"] for r in engine.apply(rows, non_vip_or_null)] == [2, 3]

    strict_int = FilterSpec(
        conditions=[CompareCondition(kind="compare", column="vip", op="eq", value=1)]
    )
    assert list(engine.apply(rows, strict_int)) == []


def test_column_appenders_constant_concat_coalesce_compute():
    rows = [
        {
            "first": "Alice",
            "last": "Smith",
            "nick": None,
            "price": 19.99,
            "qty": 3,
            "divisor": 2,
        },
        {
            "first": "Bob",
            "last": None,
            "nick": "Bobby",
            "price": 10.0,
            "qty": 0,
            "divisor": 0,
        },
    ]
    rules = [
        AddConstantRule(kind="add_constant", column="report_name", value="daily_sales"),
        ConcatRule(
            kind="concat",
            column="full_name",
            columns=["first", "last"],
            separator=" ",
            skip_nulls=True,
        ),
        CoalesceRule(
            kind="coalesce",
            column="display_name",
            columns=["nick", "first"],
            default="anonymous",
        ),
        ComputeRule(
            kind="compute",
            column="subtotal",
            left="price",
            op="mul",
            right_column="qty",
            round_digits=2,
        ),
        ComputeRule(
            kind="compute",
            column="avg_unit",
            left="subtotal",
            op="div",
            right_column="divisor",
            round_digits=2,
            on_error="null",
        ),
        ComputeRule(
            kind="compute",
            column="with_tax",
            left="subtotal",
            op="mul",
            right_value=1.1,
            round_digits=2,
        ),
    ]
    result = list(NormalizationPipeline().apply(rows, rules))
    assert result[0]["report_name"] == "daily_sales"
    assert result[0]["full_name"] == "Alice Smith"
    assert result[0]["display_name"] == "Alice"
    assert result[0]["subtotal"] == 59.97
    assert result[0]["avg_unit"] == 29.98
    assert result[0]["with_tax"] == 65.97

    assert result[1]["full_name"] == "Bob"
    assert result[1]["display_name"] == "Bobby"
    assert result[1]["subtotal"] == 0.0
    assert result[1]["avg_unit"] is None

    # overwrite=False protects existing columns
    with pytest.raises(RuntimeFailure, match="normalization_failed"):
        list(
            NormalizationPipeline().apply(
                [{"a": 1}],
                [AddConstantRule(kind="add_constant", column="a", value=2, overwrite=False)],
            )
        )


def test_cli_filter_and_dataset_append_strict_and_union(tmp_path):
    ops = catalog()["operations"]
    assert isinstance(ops, dict)
    assert {"transform.filter@1", "transform.append@1"}.issubset(ops)

    store = LocalDatasetStore(tmp_path)
    ds_us = store.publish(
        Commit(key="1" * 64, fingerprint="a" * 64),
        [{"id": 1, "name": "Alice", "amount": 120}, {"id": 2, "name": "Bob", "amount": 40}],
    )
    ds_eu = store.publish(
        Commit(key="2" * 64, fingerprint="b" * 64),
        [{"id": 3, "name": "Claire", "amount": 200, "vat": 40}],
    )
    base_req = json.loads((EXAMPLES / "extract.json").read_text())

    # Strict append fails when columns differ
    strict_append = {
        **base_req,
        "operation": "transform.append@1",
        "context": base_req["context"] | {"task_id": "append_strict"},
        "bindings": {"store": "staging"},
        "inputs": {
            "datasets": [
                {"store": "staging", "manifest": ds_us.manifest},
                {"store": "staging", "manifest": ds_eu.manifest},
            ]
        },
        "arguments": {"schema_mode": "strict"},
    }
    with pytest.raises(RuntimeFailure, match="schema_mismatch"):
        execute(json.dumps(strict_append), tmp_path)

    # Union append aligns schemas and appends source_column labels
    union_append = {
        **strict_append,
        "context": base_req["context"] | {"task_id": "append_union"},
        "arguments": {
            "schema_mode": "union",
            "source_column": "region",
            "source_labels": ["US", "EU"],
        },
    }
    appended = json.loads(execute(json.dumps(union_append), tmp_path).removeprefix("DF_RESULT "))
    assert appended["metrics"] == {"dataset_rows": 3, "datasets_appended": 2, "rows_written": 3}

    # Filter the merged dataset for report rows with amount >= 100
    filter_req = {
        **base_req,
        "operation": "transform.filter@1",
        "context": base_req["context"] | {"task_id": "filter_report"},
        "bindings": {"store": "staging"},
        "inputs": appended["outputs"],
        "arguments": {
            "conditions": [{"kind": "compare", "column": "amount", "op": "gte", "value": 100}]
        },
    }
    filtered = json.loads(execute(json.dumps(filter_req), tmp_path).removeprefix("DF_RESULT "))
    assert filtered["metrics"] == {"rows_in": 3, "rows_out": 2, "rows_written": 2}
    report_rows = list(store.read(filtered["outputs"]["records"]["manifest"]))
    assert report_rows == [
        {"amount": 120, "id": 1, "name": "Alice", "region": "US", "vat": None},
        {"amount": 200, "id": 3, "name": "Claire", "region": "EU", "vat": 40},
    ]

    # Unauthorized store inside RecordsListPort is rejected
    bad_store = {
        **union_append,
        "context": base_req["context"] | {"task_id": "append_bad_store"},
        "inputs": {
            "datasets": [
                {"store": "staging", "manifest": ds_us.manifest},
                {"store": "other_store", "manifest": ds_eu.manifest},
            ]
        },
    }
    with pytest.raises(RuntimeFailure, match="unknown_binding"):
        execute(json.dumps(bad_store), tmp_path)


def test_warehouse_load_append_vs_replace_modes(tmp_path):
    base_req = json.loads((EXAMPLES / "extract.json").read_text())
    extracted = json.loads(execute(json.dumps(base_req), tmp_path).removeprefix("DF_RESULT "))

    def load(run_id: str, mode: str) -> dict[str, object]:
        req = {
            **base_req,
            "operation": "warehouse.load@1",
            "context": base_req["context"] | {"run_id": run_id, "task_id": "load"},
            "bindings": {"store": "staging", "target": "warehouse_write"},
            "inputs": extracted["outputs"],
            "arguments": {"table": "dim_customers", "mode": mode},
        }
        return json.loads(execute(json.dumps(req), tmp_path).removeprefix("DF_RESULT "))

    load("run-1", "append")
    load("run-2", "append")
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (200,)

    # Replace mode atomically replaces prior rows with the new batch
    load("run-3", "replace")
    with closing(sqlite3.connect(tmp_path / "warehouse.sqlite3")) as db:
        assert db.execute("SELECT COUNT(*) FROM dim_customers").fetchone() == (100,)
