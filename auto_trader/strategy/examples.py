from __future__ import annotations

from ..types import InternalEvent, OrderMutation
from .base import Strategy


class NoopStrategy(Strategy):
    """Receives events and never trades. Useful for smoke-testing the pipeline."""

    name = "noop"

    async def on_event(self, event: InternalEvent) -> list[OrderMutation]:
        return []
