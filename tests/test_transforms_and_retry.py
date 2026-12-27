"""Tests for transform.join@1, transform.aggregate@1, and bounded HTTP retry/backoff."""

import json
from pathlib import Path

import httpx
import pytest

from dagfoundry_container.catalog import catalog
from dagfoundry_container.cli import execute
from dagfoundry_container.contracts import Empty
from dagfoundry_container.errors import RuntimeFailure
from dagfoundry_container.extractors.contracts import RestSettings
from dagfoundry_container.extractors.http import HttpxSessionFactory
from dagfoundry_container.extractors.rest import RestApiExtractor
from dagfoundry_container.ports import Commit
from dagfoundry_container.storage import LocalDatasetStore
from dagfoundry_container.transforms.aggregate import aggregate_rows
from dagfoundry_container.transforms.contracts import AggregateMetric, AggregateSpec, JoinSpec
from dagfoundry_container.transforms.join import join_rows

EXAMPLES = Path(__file__).parents[1] / "examples"


def test_join_modes_null_keys_and_memory_limit():
    left = [
        {"id": 1, "name": "Alice", "note": "L1"},
        {"id": 2, "name": "Bob", "note": "L2"},
        {"id": None, "name": "NoKey", "note": "L3"},
    ]
    right = [
        {"id": 1, "tier": "gold", "note": "R1"},
        {"id": 3, "tier": "silver", "note": "R3"},
        {"id": None, "tier": "none", "note": "R4"},
    ]

    inner = list(join_rows(left, right, JoinSpec(how="inner", left_on=["id"], right_on=["id"])))
    assert inner == [{"id": 1, "name": "Alice", "note": "L1", "right_note": "R1", "tier": "gold"}]

    left_out = list(join_rows(left, right, JoinSpec(how="left", left_on=["id"], right_on=["id"])))
    assert len(left_out) == 3
    assert left_out[1] == {
        "id": 2,
        "name": "Bob",
        "note": "L2",
        "right_note": None,
        "tier": None,
    }

    full_out = list(join_rows(left, right, JoinSpec(how="full", left_on=["id"], right_on=["id"])))
    assert len(full_out) == 5

    with pytest.raises(RuntimeFailure, match="memory_limit_exceeded"):
        list(
            join_rows(
                left,
                right,
                JoinSpec(how="inner", left_on=["id"], right_on=["id"], max_right_rows=2),
            )
        )


def test_aggregate_group_by_and_grand_total_and_memory_limit():
    rows = [
        {"region": "US", "customer": "a", "amount": 100.0},
        {"region": "US", "customer": "a", "amount": 50.0},
        {"region": "US", "customer": "b", "amount": None},
        {"region": "EU", "customer": "c", "amount": 200.0},
    ]
    spec = AggregateSpec(
        group_by=["region"],
        metrics=[
            AggregateMetric(name="rows", op="count"),
            AggregateMetric(name="paid_rows", op="count", column="amount"),
            AggregateMetric(name="unique_customers", op="count_distinct", column="customer"),
            AggregateMetric(name="total", op="sum", column="amount", round_digits=2),
            AggregateMetric(name="avg_amt", op="avg", column="amount", round_digits=2),
            AggregateMetric(name="min_amt", op="min", column="amount"),
            AggregateMetric(name="max_amt", op="max", column="amount"),
        ],
    )
    out = list(aggregate_rows(rows, spec))
    assert out == [
        {
            "region": "US",
            "rows": 3,
            "paid_rows": 2,
            "unique_customers": 2,
            "total": 150.0,
            "avg_amt": 75.0,
            "min_amt": 50.0,
            "max_amt": 100.0,
        },
        {
            "region": "EU",
            "rows": 1,
            "paid_rows": 1,
            "unique_customers": 1,
            "total": 200.0,
            "avg_amt": 200.0,
            "min_amt": 200.0,
            "max_amt": 200.0,
        },
    ]

    # Empty dataset with no group_by still emits one summary row
    grand = list(aggregate_rows([], AggregateSpec(metrics=[AggregateMetric(name="n", op="count")])))
    assert grand == [{"n": 0}]

    with pytest.raises(RuntimeFailure, match="memory_limit_exceeded"):
        list(
            aggregate_rows(
                rows,
                AggregateSpec(
                    group_by=["region"],
                    metrics=[AggregateMetric(name="n", op="count")],
                    max_groups=1,
                ),
            )
        )


def test_cli_join_then_aggregate_pipeline(tmp_path):
    ops = catalog()["operations"]
    assert isinstance(ops, dict)
    assert {"transform.join@1", "transform.aggregate@1"}.issubset(ops)

    store = LocalDatasetStore(tmp_path)
    customers = store.publish(
        Commit(key="1" * 64, fingerprint="a" * 64),
        [{"customer_id": 1, "region": "US"}, {"customer_id": 2, "region": "EU"}],
    )
    orders = store.publish(
        Commit(key="2" * 64, fingerprint="b" * 64),
        [
            {"customer_id": 1, "amount": 100.0},
            {"customer_id": 1, "amount": 50.0},
            {"customer_id": 2, "amount": 75.0},
        ],
    )
    base_req = json.loads((EXAMPLES / "extract.json").read_text())

    join_req = {
        **base_req,
        "operation": "transform.join@1",
        "context": base_req["context"] | {"task_id": "join"},
        "bindings": {"store": "staging"},
        "inputs": {
            "left": {"store": "staging", "manifest": orders.manifest},
            "right": {"store": "staging", "manifest": customers.manifest},
        },
        "arguments": {
            "how": "inner",
            "left_on": ["customer_id"],
            "right_on": ["customer_id"],
        },
    }
    joined = json.loads(execute(json.dumps(join_req), tmp_path).removeprefix("DF_RESULT "))

    agg_req = {
        **base_req,
        "operation": "transform.aggregate@1",
        "context": base_req["context"] | {"task_id": "agg"},
        "bindings": {"store": "staging"},
        "inputs": joined["outputs"],
        "arguments": {
            "group_by": ["region"],
            "metrics": [
                {"name": "order_count", "op": "count"},
                {"name": "revenue", "op": "sum", "column": "amount", "round_digits": 2},
            ],
        },
    }
    agged = json.loads(execute(json.dumps(agg_req), tmp_path).removeprefix("DF_RESULT "))
    rows = list(store.read(agged["outputs"]["records"]["manifest"]))
    assert rows == [
        {"order_count": 2, "region": "US", "revenue": 150.0},
        {"order_count": 1, "region": "EU", "revenue": 75.0},
    ]

    # Unauthorized store in JoinInputs is rejected
    bad_join = {
        **join_req,
        "context": base_req["context"] | {"task_id": "bad_join"},
        "inputs": {
            "left": {"store": "staging", "manifest": orders.manifest},
            "right": {"store": "other", "manifest": customers.manifest},
        },
    }
    with pytest.raises(RuntimeFailure, match="unknown_binding"):
        execute(json.dumps(bad_join), tmp_path)


def test_http_retry_backoff_and_retry_after(monkeypatch):
    attempts = 0
    sleeps: list[float] = []

    def serve(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "1.5"})
        if attempts == 2:
            return httpx.Response(503)
        return httpx.Response(200, json=[{"id": 42}])

    real_client = httpx.Client
    transport = httpx.MockTransport(serve)
    monkeypatch.setattr(httpx, "Client", lambda **kw: real_client(transport=transport, **kw))

    extractor = RestApiExtractor(
        settings=RestSettings(
            url="https://example.invalid/items",
            max_retries=3,
            backoff_seconds=0.25,
        ),
        arguments=Empty(),
        sessions=HttpxSessionFactory(sleep=sleeps.append),
    )
    assert list(extractor.extract()) == [{"id": 42}]
    assert attempts == 3
    assert sleeps == [1.5, 0.5]

    # Non-retryable 400 fails immediately without sleeping
    sleeps.clear()
    bad_calls = 0

    def fail_400(_request: httpx.Request) -> httpx.Response:
        nonlocal bad_calls
        bad_calls += 1
        return httpx.Response(400)

    bad_transport = httpx.MockTransport(fail_400)
    monkeypatch.setattr(httpx, "Client", lambda **kw: real_client(transport=bad_transport, **kw))
    with pytest.raises(RuntimeFailure, match="source_request_failed"):
        list(extractor.extract())
    assert bad_calls == 1 and sleeps == []
