"""Trade executor: PLACE/MODIFY/CANCEL, validation, failures, cancellation and shutdown."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from decimal import Decimal

import pytest

from common.csv_io import read_rows
from order_executor.clock import SystemClock
from order_executor.models import (
    ExecutionStatus,
    InvalidOrderError,
    OrderAction,
    OrderRequest,
)
from order_executor.simulated_exchange import ORDER_HEADER
from tests.order_executor.conftest import Harness

Factory = Callable[..., Harness]


async def test_place_action(make_harness: Factory) -> None:
    h = make_harness()
    await h.executor.start()
    result = await h.executor.submit(
        {"action": "PLACE", "order_id": "ORD001", "instrument": "INFY", "quantity": 10, "price": 1500}
    )
    assert result.status is ExecutionStatus.ACCEPTED
    assert result.ok and result.dispatched
    assert result.dispatched_at_utc is not None and result.dispatched_at_utc.utcoffset().total_seconds() == 0
    assert h.exchange.book["ORD001"].quantity == 10

    rows = read_rows(h.csv_path)
    assert tuple(rows[0].keys()) == ORDER_HEADER
    assert rows[0]["action"] == "PLACE"
    assert rows[0]["order_id"] == "ORD001"
    assert rows[0]["instrument"] == "INFY"
    assert rows[0]["quantity"] == "10"
    assert rows[0]["price"] == "1500"
    assert rows[0]["status"] == "ACCEPTED"
    assert rows[0]["timestamp"].endswith("Z")


async def test_modify_action(make_harness: Factory) -> None:
    h = make_harness()
    await h.executor.start()
    await h.executor.place("ORD001", "INFY", 10, 1500)
    result = await h.executor.modify("ORD001", quantity=20, price=Decimal("1499.5"))
    assert result.status is ExecutionStatus.MODIFIED
    entry = h.exchange.book["ORD001"]
    assert (entry.quantity, entry.price) == (20, Decimal("1499.5"))
    row = read_rows(h.csv_path)[-1]
    assert (row["action"], row["instrument"], row["quantity"], row["price"], row["status"]) == (
        "MODIFY",
        "INFY",
        "20",
        "1499.5",
        "MODIFIED",
    )


async def test_cancel_action(make_harness: Factory) -> None:
    h = make_harness()
    await h.executor.start()
    await h.executor.place("ORD001", "TCS", 5, 3500)
    result = await h.executor.cancel("ORD001")
    assert result.status is ExecutionStatus.CANCELLED
    again = await h.executor.cancel("ORD001")
    assert again.status is ExecutionStatus.REJECTED and again.dispatched  # exchange-side rejection
    assert [r["status"] for r in read_rows(h.csv_path)] == ["ACCEPTED", "CANCELLED", "REJECTED"]


async def test_exchange_rejections_for_unknown_and_duplicate_orders(make_harness: Factory) -> None:
    h = make_harness()
    await h.executor.start()
    assert (await h.executor.modify("NOPE", quantity=1)).message == "unknown order_id"
    await h.executor.place("ORD001", "INFY", 1, 1)
    dup = await h.executor.place("ORD001", "INFY", 1, 1)
    assert dup.status is ExecutionStatus.REJECTED and dup.message == "duplicate order_id"


@pytest.mark.parametrize(
    "payload",
    [
        {"action": "BUY", "order_id": "X"},
        {"action": "PLACE", "order_id": "", "instrument": "INFY", "quantity": 1, "price": 1},
        {"action": "PLACE", "order_id": "X", "quantity": 1, "price": 1},
        {"action": "PLACE", "order_id": "X", "instrument": "INFY", "quantity": 0, "price": 1},
        {"action": "PLACE", "order_id": "X", "instrument": "INFY", "quantity": 1.5, "price": 1},
        {"action": "PLACE", "order_id": "X", "instrument": "INFY", "quantity": 1, "price": -1},
        {"action": "PLACE", "order_id": "X", "instrument": "INFY", "quantity": 1, "price": "abc"},
        {"action": "MODIFY", "order_id": "X"},
        {"action": "CANCEL"},
    ],
)
async def test_invalid_requests_rejected_without_using_a_slot(make_harness: Factory, payload: dict[str, object]) -> None:
    h = make_harness()
    await h.executor.start()
    result = await h.executor.submit(payload)
    assert result.status is ExecutionStatus.REJECTED
    assert not result.dispatched
    assert result.message.startswith("invalid request")
    assert h.limiter.stats.granted == 0
    assert h.exchange.records == []


def test_order_request_validation_rules() -> None:
    OrderRequest(OrderAction.CANCEL, "ORD1").validate()
    OrderRequest(OrderAction.MODIFY, "ORD1", price=Decimal("1")).validate()
    with pytest.raises(InvalidOrderError):
        OrderRequest(OrderAction.PLACE, "ORD1", "INFY", 1, None).validate()
    with pytest.raises(InvalidOrderError):
        OrderRequest(OrderAction.PLACE, "ORD1", "INFY", True, Decimal(1)).validate()  # type: ignore[arg-type]
    req = OrderRequest.from_dict({"action": "place", "order_id": " ORD9 ", "instrument": "INFY", "quantity": 3, "price": 10.25})
    assert (req.action, req.order_id, req.price) == (OrderAction.PLACE, "ORD9", Decimal("10.25"))


async def test_exchange_failure_reported_and_dispatcher_survives(make_harness: Factory) -> None:
    h = make_harness(failure_injector=lambda req: req.order_id == "BAD")
    await h.executor.start()
    bad = await h.executor.place("BAD", "INFY", 1, 1)
    good = await h.executor.place("GOOD", "INFY", 1, 1)
    assert bad.status is ExecutionStatus.FAILED and bad.dispatched
    assert "exchange error" in bad.message
    assert good.status is ExecutionStatus.ACCEPTED
    assert h.executor.running
    assert [(r["order_id"], r["status"]) for r in read_rows(h.csv_path)] == [("BAD", "FAILED"), ("GOOD", "ACCEPTED")]


async def test_exchange_timeout_reported_as_failure(make_harness: Factory) -> None:
    h = make_harness(clock=SystemClock(), latency_s=0.5, exchange_timeout_s=0.05)
    await h.executor.start()
    result = await h.executor.place("SLOW", "INFY", 1, 1)
    assert result.status is ExecutionStatus.FAILED
    assert result.message == "exchange timeout"
    assert h.executor.running


async def test_csv_write_failure_does_not_fail_the_action(make_harness: Factory) -> None:
    h = make_harness()
    h.csv_path.parent.mkdir(parents=True, exist_ok=True)
    h.csv_path.mkdir()  # a directory where the CSV file should be
    await h.executor.start()
    result = await h.executor.place("ORD001", "INFY", 1, 1)
    assert result.status is ExecutionStatus.ACCEPTED
    assert h.exchange.csv_write_failures == 1
    assert len(h.exchange.records) == 1


async def test_producer_cancellation_skips_dispatch(make_harness: Factory) -> None:
    h = make_harness(max_actions=1, window_s=60.0)
    h = make_harness(clock=SystemClock(), max_actions=1, window_s=60.0)
    await h.executor.start()
    await h.executor.place("A", "INFY", 1, 1)  # uses the only slot for the next 60s
    blocked = asyncio.create_task(h.executor.place("B", "INFY", 1, 1))  # dispatcher waits for a slot
    queued = asyncio.create_task(h.executor.place("C", "INFY", 1, 1))  # waits in the queue
    await asyncio.sleep(0.05)
    queued.cancel()
    with pytest.raises(asyncio.CancelledError):
        await queued
    await h.executor.stop(drain=False)
    result_b = await blocked
    assert result_b.status is ExecutionStatus.REJECTED and not result_b.dispatched
    assert [r.order_id for r in h.exchange.records] == ["A"]


async def test_producer_cancelled_while_awaiting_slot_is_not_sent(make_harness: Factory) -> None:
    h = make_harness(clock=SystemClock(), max_actions=1, window_s=0.3)
    await h.executor.start()
    await h.executor.place("A", "INFY", 1, 1)
    waiting = asyncio.create_task(h.executor.place("B", "INFY", 1, 1))  # dispatcher waits ~0.3s for a slot
    await asyncio.sleep(0.05)
    waiting.cancel()
    result_c = await asyncio.wait_for(h.executor.place("C", "INFY", 1, 1), timeout=2.0)
    assert result_c.status is ExecutionStatus.ACCEPTED
    assert [r.order_id for r in h.exchange.records] == ["A", "C"]
    assert h.executor.skipped_cancelled == 1


async def test_graceful_shutdown_drains_queue(make_harness: Factory) -> None:
    h = make_harness()
    await h.executor.start()
    futures = [await h.executor.enqueue(OrderRequest(OrderAction.PLACE, f"O{i}", "INFY", 1, Decimal(1))) for i in range(25)]
    await h.executor.stop(drain=True)
    results = [f.result() for f in futures]
    assert all(r.status is ExecutionStatus.ACCEPTED for r in results)
    assert len(read_rows(h.csv_path)) == 25
    assert not h.executor.running


async def test_shutdown_without_drain_rejects_pending_and_new_requests(make_harness: Factory) -> None:
    h = make_harness(clock=SystemClock(), max_actions=2, window_s=60.0)
    await h.executor.start()
    futures = [await h.executor.enqueue(OrderRequest(OrderAction.PLACE, f"O{i}", "INFY", 1, Decimal(1))) for i in range(5)]
    await asyncio.sleep(0.05)
    await h.executor.stop(drain=False)
    statuses = [f.result().status for f in futures]
    assert statuses[:2] == [ExecutionStatus.ACCEPTED] * 2
    assert statuses[2:] == [ExecutionStatus.REJECTED] * 3  # resolved, never left hanging
    late = await h.executor.place("LATE", "INFY", 1, 1)
    assert late.status is ExecutionStatus.REJECTED and late.message == "executor is shutting down"


async def test_drain_timeout_bounds_shutdown(make_harness: Factory) -> None:
    h = make_harness(clock=SystemClock(), max_actions=1, window_s=60.0)
    await h.executor.start()
    futures = [await h.executor.enqueue(OrderRequest(OrderAction.CANCEL, f"O{i}")) for i in range(3)]
    await asyncio.wait_for(h.executor.stop(drain=True, timeout_s=0.1), timeout=2.0)
    assert all(f.done() for f in futures)


async def test_submit_before_start_raises(make_harness: Factory) -> None:
    h = make_harness()
    with pytest.raises(RuntimeError):
        await h.executor.cancel("X")
