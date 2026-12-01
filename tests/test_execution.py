import asyncio
import json
import logging
import sqlite3
import time

import pytest

from auto_trader.attribution import AttributionStore
from auto_trader.execution import ExecutionEngine, Result
from auto_trader.types import CancelOrder, InsertOrder, OrderType, Side


class FakeClient:
    def __init__(self, place=None, cancel=None, raises=None):
        self.place = place or {"success": True, "orderID": "0xorder"}
        self.cancel = cancel
        self.raises = raises
        self.calls = []

    async def place_order(self, token_id, side, price, size, order_type, expiration=None):
        self.calls.append(("place", token_id, side, price, size, order_type, expiration))
        if self.raises:
            raise self.raises
        return self.place

    async def cancel_order(self, order_id):
        self.calls.append(("cancel", order_id))
        return self.cancel or {"canceled": [order_id], "not_canceled": {}}


def records(caplog):
    return [r.order_record for r in caplog.records if hasattr(r, "order_record")]


@pytest.fixture
def store():
    s = AttributionStore()
    yield s
    s.close()


async def test_dry_run_logs_and_records(store, caplog):
    caplog.set_level(logging.INFO)
    engine = ExecutionEngine(store, dry_run=True)
    res = await engine.submit(InsertOrder("tok", Side.BUY, 0.42, 10, strategy_id="s1"))
    assert res.result is Result.DRY_RUN and res.order_id.startswith("dry-")
    assert store.strategy_for(res.order_id) == "s1"
    (rec,) = records(caplog)
    assert rec["strategy_id"] == "s1" and rec["action"] == "insert" and rec["result"] == "dry_run"
    assert rec["order_id"] == res.order_id
    assert rec["mutation"] == {
        "token_id": "tok",
        "side": "BUY",
        "price": 0.42,
        "size": 10,
        "order_type": "GTC",
        "expiration": None,
    }
    assert json.loads(caplog.records[-1].getMessage())["order_id"] == res.order_id
    assert "ts" in rec

    cancel = await engine.submit(CancelOrder(res.order_id, strategy_id="s1"))
    assert cancel.result is Result.DRY_RUN and store.status_of(res.order_id) == "cancelled"


async def test_live_insert_records_exchange_order_id(store, caplog):
    caplog.set_level(logging.INFO)
    client = FakeClient()
    engine = ExecutionEngine(store, client=client, dry_run=False)
    res = await engine.submit(InsertOrder("tok", "SELL", 0.6, 5, order_type="FOK", strategy_id="s1"))
    assert res == type(res)(Result.ACCEPTED, order_id="0xorder")
    assert client.calls == [("place", "tok", Side.SELL, 0.6, 5, OrderType.FOK, None)]
    assert store.strategy_for("0xorder") == "s1"
    assert records(caplog)[0]["order_id"] == "0xorder"


async def test_live_cancel_attribution(store):
    client = FakeClient()
    engine = ExecutionEngine(store, client=client, dry_run=False)
    await engine.submit(InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="owner"))

    other = await engine.submit(CancelOrder("0xorder", strategy_id="intruder"))
    unknown = await engine.submit(CancelOrder("0xnope", strategy_id="owner"))
    ok = await engine.submit(CancelOrder("0xorder", strategy_id="owner"))
    assert other.result is Result.REJECTED and "belongs to strategy owner" in other.error
    assert unknown.result is Result.REJECTED
    assert ok.result is Result.ACCEPTED and store.status_of("0xorder") == "cancelled"
    assert [c[0] for c in client.calls] == ["place", "cancel"]


async def test_cancel_not_cancelled_by_exchange(store):
    client = FakeClient(cancel={"canceled": [], "not_canceled": {"0xorder": "already filled"}})
    engine = ExecutionEngine(store, client=client, dry_run=False)
    await engine.submit(InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="s"))
    res = await engine.submit(CancelOrder("0xorder", strategy_id="s"))
    assert res.result is Result.ERROR and res.error == "already filled"
    assert store.status_of("0xorder") == "open"


@pytest.mark.parametrize(
    "mutation",
    [
        InsertOrder("tok", Side.BUY, 0.5, 1),  # no strategy_id
        InsertOrder("", Side.BUY, 0.5, 1, strategy_id="s"),
        InsertOrder("tok", "HOLD", 0.5, 1, strategy_id="s"),
        InsertOrder("tok", Side.BUY, 1.0, 1, strategy_id="s"),
        InsertOrder("tok", Side.BUY, float("nan"), 1, strategy_id="s"),
        InsertOrder("tok", Side.BUY, 0.5, 0, strategy_id="s"),
        InsertOrder("tok", Side.BUY, 0.5, 1, order_type="IOC", strategy_id="s"),
        CancelOrder("", strategy_id="s"),
        InsertOrder("tok", Side.BUY, 0.5, 1, order_type="GTD", strategy_id="s"),
        InsertOrder(
            "tok", Side.BUY, 0.5, 1, order_type="GTD", expiration=int(time.time()) + 30, strategy_id="s"
        ),
        InsertOrder("tok", Side.BUY, 0.5, 1, expiration=int(time.time()) + 3600, strategy_id="s"),
    ],
)
async def test_validation_rejects_without_calling_client(store, caplog, mutation):
    client = FakeClient()
    res = await ExecutionEngine(store, client=client, dry_run=False).submit(mutation)
    assert res.result is Result.REJECTED
    assert client.calls == []
    assert records(caplog)[0]["result"] == "rejected"


async def test_exchange_failure_is_logged_not_raised(store, caplog):
    engine = ExecutionEngine(store, client=FakeClient(raises=RuntimeError("503")), dry_run=False)
    res = await engine.submit(InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="s"))
    assert res.result is Result.ERROR and "503" in res.error
    assert records(caplog)[0]["result"] == "error"


async def test_unsuccessful_place_response(store):
    client = FakeClient(place={"success": False, "errorMsg": "not enough balance", "orderID": ""})
    res = await ExecutionEngine(store, client=client, dry_run=False).submit(
        InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="s")
    )
    assert res.result is Result.ERROR and res.error == "not enough balance"


def test_live_requires_client(store):
    with pytest.raises(ValueError):
        ExecutionEngine(store, dry_run=False)


async def test_cancelled_submit_still_records_in_flight_order(store):
    gate = asyncio.Event()

    class SlowClient(FakeClient):
        async def place_order(self, *args):
            await gate.wait()
            return await super().place_order(*args)

    engine = ExecutionEngine(store, client=SlowClient(), dry_run=False)
    task = asyncio.create_task(engine.submit(InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="s")))
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    gate.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.strategy_for("0xorder") == "s"


async def test_attribution_failure_keeps_exchange_order_id(store, caplog):
    def broken(*args, **kwargs):
        raise sqlite3.OperationalError("disk full")

    store.record = broken
    res = await ExecutionEngine(store, client=FakeClient(), dry_run=False).submit(
        InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="s")
    )
    assert res.result is Result.ERROR and res.order_id == "0xorder" and "disk full" in res.error
    assert records(caplog)[0]["order_id"] == "0xorder"


async def test_gtd_passes_expiration(store):
    client = FakeClient()
    expiry = int(time.time()) + 3600
    res = await ExecutionEngine(store, client=client, dry_run=False).submit(
        InsertOrder("tok", Side.BUY, 0.5, 1, order_type=OrderType.GTD, expiration=expiry, strategy_id="s")
    )
    assert res.result is Result.ACCEPTED
    assert client.calls[0][-2:] == (OrderType.GTD, expiry)
