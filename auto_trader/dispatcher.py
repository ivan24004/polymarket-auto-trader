"""Fans market events out to strategies and forwards their mutations to execution."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Iterable
from typing import Protocol

from .strategy.base import Strategy
from .types import CancelOrder, InsertOrder, InternalEvent, OrderMutation

log = logging.getLogger(__name__)


class MutationSink(Protocol):
    async def submit(self, mutation: OrderMutation): ...


class Dispatcher:
    def __init__(
        self,
        queue: asyncio.Queue[InternalEvent],
        strategies: Iterable[Strategy],
        engine: MutationSink,
    ) -> None:
        self.queue = queue
        self.strategies = list(strategies)
        self.engine = engine
        names = [s.name for s in self.strategies]
        duplicates = {n for n in names if names.count(n) > 1}
        if duplicates:
            raise ValueError(f"duplicate strategy names: {sorted(duplicates)}")

    async def run(self) -> None:
        while True:
            event = await self.queue.get()
            try:
                await self.dispatch(event)
            finally:
                self.queue.task_done()

    async def dispatch(self, event: InternalEvent) -> None:
        results = await asyncio.gather(*(s.on_event(event) for s in self.strategies), return_exceptions=True)
        for strategy, result in zip(self.strategies, results, strict=False):
            if isinstance(result, BaseException):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                log.error(
                    "strategy %s raised on %s event for %s",
                    strategy.name,
                    event.kind.value,
                    event.token_id,
                    exc_info=result,
                )
                continue
            for mutation in result or ():
                stamped = self._stamp(strategy, mutation)
                if stamped is not None:
                    await self.engine.submit(stamped)

    @staticmethod
    def _stamp(strategy: Strategy, mutation: OrderMutation) -> OrderMutation | None:
        if not isinstance(mutation, (InsertOrder, CancelOrder)):
            log.error("strategy %s returned non-mutation %r; dropped", strategy.name, mutation)
            return None
        if mutation.strategy_id is not None:
            log.error(
                "strategy %s set strategy_id=%r on %r; dropped (strategy_id is assigned by the dispatcher)",
                strategy.name,
                mutation.strategy_id,
                mutation,
            )
            return None
        return dataclasses.replace(mutation, strategy_id=strategy.name)
