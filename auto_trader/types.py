"""Core data types shared by the feed, strategies, dispatcher and execution engine."""

from __future__ import annotations

import enum
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


class EventKind(str, enum.Enum):
    BOOK = "book"
    PRICE_CHANGE = "price_change"
    LAST_TRADE_PRICE = "last_trade_price"
    TICK_SIZE_CHANGE = "tick_size_change"


class Side(str, enum.Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderType(str, enum.Enum):
    GTC = "GTC"
    GTD = "GTD"
    FOK = "FOK"
    FAK = "FAK"


@dataclass(frozen=True)
class PriceLevel:
    price: float
    size: float


@dataclass(frozen=True)
class InternalEvent:
    """Normalized market data event for a single outcome token.

    For ``BOOK`` events ``bids``/``asks`` are a full snapshot; for ``PRICE_CHANGE``
    events they hold only the changed levels (``size == 0`` means the level was
    removed). Bids are sorted best (highest) first, asks best (lowest) first.
    ``timestamp`` is exchange time in epoch seconds. Kind-specific fields
    (e.g. last trade price/side, tick sizes) are in ``payload``.
    """

    token_id: str
    kind: EventKind
    timestamp: float
    bids: tuple[PriceLevel, ...] = ()
    asks: tuple[PriceLevel, ...] = ()
    market: str = ""
    payload: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class InsertOrder:
    token_id: str
    side: Side
    price: float
    size: float
    order_type: OrderType = OrderType.GTC
    expiration: int | None = None  # epoch seconds; required for GTD, unset otherwise
    strategy_id: str | None = None


@dataclass(frozen=True)
class CancelOrder:
    order_id: str
    strategy_id: str | None = None


OrderMutation = InsertOrder | CancelOrder
