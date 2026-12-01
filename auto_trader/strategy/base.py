from __future__ import annotations

from abc import ABC, abstractmethod

from ..types import InternalEvent, OrderMutation


class Strategy(ABC):
    """Base class for trading strategies.

    Strategies return mutations with ``strategy_id`` left as ``None``; the
    dispatcher stamps ``strategy_id = self.name`` and rejects mutations that
    already carry one.
    """

    name: str

    def __init__(self, name: str | None = None) -> None:
        if name is not None:
            self.name = name
        if not getattr(self, "name", None):
            raise ValueError(f"{type(self).__name__} must define a non-empty name")

    @abstractmethod
    async def on_event(self, event: InternalEvent) -> list[OrderMutation]: ...
