import asyncio

import pytest

from auto_trader.dispatcher import Dispatcher
from auto_trader.strategy.base import Strategy
from auto_trader.types import CancelOrder, EventKind, InsertOrder, InternalEvent, Side

EVENT = InternalEvent(token_id="t", kind=EventKind.BOOK, timestamp=0.0)


class Recorder:
    def __init__(self):
        self.submitted = []

    async def submit(self, mutation):
        self.submitted.append(mutation)


class Fixed(Strategy):
    name = "fixed"

    def __init__(self, mutations, name=None):
        super().__init__(name)
        self.mutations = mutations

    async def on_event(self, event):
        return list(self.mutations)


class Boom(Strategy):
    name = "boom"

    async def on_event(self, event):
        raise RuntimeError("boom")


async def test_stamps_strategy_id_from_name():
    sink = Recorder()
    a = Fixed([InsertOrder("t", Side.BUY, 0.5, 1)], name="a")
    b = Fixed([CancelOrder("o1")], name="b")
    await Dispatcher(asyncio.Queue(), [a, b], sink).dispatch(EVENT)
    assert [(type(m), m.strategy_id) for m in sink.submitted] == [(InsertOrder, "a"), (CancelOrder, "b")]


async def test_rejects_preset_strategy_id_and_non_mutations():
    sink = Recorder()
    s = Fixed([InsertOrder("t", Side.BUY, 0.5, 1, strategy_id="other"), "junk", CancelOrder("o")])
    await Dispatcher(asyncio.Queue(), [s], sink).dispatch(EVENT)
    assert sink.submitted == [CancelOrder("o", strategy_id="fixed")]


async def test_strategy_exception_is_isolated():
    sink = Recorder()
    await Dispatcher(asyncio.Queue(), [Boom(), Fixed([CancelOrder("o")])], sink).dispatch(EVENT)
    assert sink.submitted == [CancelOrder("o", strategy_id="fixed")]


async def test_run_consumes_queue():
    sink = Recorder()
    queue = asyncio.Queue()
    task = asyncio.create_task(Dispatcher(queue, [Fixed([CancelOrder("o")])], sink).run())
    await queue.put(EVENT)
    await asyncio.wait_for(queue.join(), 2)
    task.cancel()
    assert len(sink.submitted) == 1


def test_duplicate_names_rejected():
    with pytest.raises(ValueError):
        Dispatcher(asyncio.Queue(), [Fixed([]), Fixed([])], Recorder())


def test_strategy_requires_name():
    class Nameless(Strategy):
        async def on_event(self, event):
            return []

    with pytest.raises(ValueError):
        Nameless()
