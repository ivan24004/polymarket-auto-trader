"""Polymarket CLOB market-channel WebSocket consumer."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Iterable, Mapping
from typing import Any

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from .types import EventKind, InternalEvent, PriceLevel

log = logging.getLogger(__name__)

MARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


def _levels(raw: Iterable[Mapping] | None, descending: bool) -> tuple[PriceLevel, ...]:
    levels = [PriceLevel(float(lvl["price"]), float(lvl["size"])) for lvl in raw or ()]
    levels.sort(key=lambda lvl: lvl.price, reverse=descending)
    return tuple(levels)


def _timestamp(raw: dict[str, Any]) -> float:
    ts = raw.get("timestamp")
    return int(ts) / 1000.0 if ts not in (None, "") else time.time()


def _split_changes(changes: Iterable[dict[str, Any]]):
    bids = [c for c in changes if str(c.get("side", "")).upper() == "BUY"]
    asks = [c for c in changes if str(c.get("side", "")).upper() == "SELL"]
    return _levels(bids, descending=True), _levels(asks, descending=False)


def normalize(raw: dict[str, Any]) -> list[InternalEvent]:
    """Convert one raw market-channel message into zero or more ``InternalEvent``s."""
    event_type = raw.get("event_type")
    ts = _timestamp(raw)
    market = raw.get("market", "")

    if event_type == EventKind.BOOK.value:
        return [
            InternalEvent(
                token_id=raw["asset_id"],
                kind=EventKind.BOOK,
                timestamp=ts,
                bids=_levels(raw.get("bids", raw.get("buys")), descending=True),
                asks=_levels(raw.get("asks", raw.get("sells")), descending=False),
                market=market,
                payload={"hash": raw.get("hash")},
            )
        ]

    if event_type == EventKind.PRICE_CHANGE.value:
        if "price_changes" in raw:
            by_token: dict[str, list[dict[str, Any]]] = {}
            for change in raw["price_changes"]:
                by_token.setdefault(change["asset_id"], []).append(change)
        else:  # legacy format: one asset per message
            by_token = {raw["asset_id"]: list(raw.get("changes", ()))}
        events = []
        for token_id, changes in by_token.items():
            bids, asks = _split_changes(changes)
            last = changes[-1] if changes else {}
            events.append(
                InternalEvent(
                    token_id=token_id,
                    kind=EventKind.PRICE_CHANGE,
                    timestamp=ts,
                    bids=bids,
                    asks=asks,
                    market=market,
                    payload={k: last[k] for k in ("best_bid", "best_ask") if k in last},
                )
            )
        return events

    if event_type == EventKind.LAST_TRADE_PRICE.value:
        return [
            InternalEvent(
                token_id=raw["asset_id"],
                kind=EventKind.LAST_TRADE_PRICE,
                timestamp=ts,
                market=market,
                payload={
                    "price": float(raw["price"]),
                    "size": float(raw.get("size", 0) or 0),
                    "side": raw.get("side"),
                    "fee_rate_bps": raw.get("fee_rate_bps"),
                },
            )
        ]

    if event_type == EventKind.TICK_SIZE_CHANGE.value:
        return [
            InternalEvent(
                token_id=raw["asset_id"],
                kind=EventKind.TICK_SIZE_CHANGE,
                timestamp=ts,
                market=market,
                payload={
                    "old_tick_size": float(raw["old_tick_size"]),
                    "new_tick_size": float(raw["new_tick_size"]),
                },
            )
        ]

    log.debug("ignoring unknown market message type %r", event_type)
    return []


class MarketFeed:
    """Subscribes to the market channel for ``token_ids`` and pushes ``InternalEvent``s
    onto ``queue``. Reconnects with exponential backoff."""

    def __init__(
        self,
        token_ids: Iterable[str],
        queue: asyncio.Queue[InternalEvent],
        url: str = MARKET_WS_URL,
        ping_interval: float = 10.0,
        max_backoff: float = 30.0,
    ) -> None:
        self.token_ids = list(token_ids)
        if not self.token_ids:
            raise ValueError("MarketFeed requires at least one token_id")
        self.queue = queue
        self.url = url
        self.ping_interval = ping_interval
        self.max_backoff = max_backoff

    async def run(self) -> None:
        backoff = 1.0
        while True:
            try:
                async with connect(self.url, ping_interval=None) as ws:
                    await ws.send(json.dumps({"assets_ids": self.token_ids, "type": "market"}))
                    log.info("subscribed to %d tokens on %s", len(self.token_ids), self.url)
                    backoff = 1.0
                    pinger = asyncio.create_task(self._keepalive(ws))
                    try:
                        async for message in ws:
                            await self._handle(message)
                    finally:
                        pinger.cancel()
            except asyncio.CancelledError:
                raise
            except (WebSocketException, OSError) as exc:
                log.warning("market feed disconnected (%s); reconnecting in %.1fs", exc, backoff)
            else:
                log.warning("market feed closed by server; reconnecting in %.1fs", backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, self.max_backoff)

    async def _keepalive(self, ws) -> None:
        while True:
            await asyncio.sleep(self.ping_interval)
            await ws.send("PING")

    async def _handle(self, message: str | bytes) -> None:
        if isinstance(message, bytes):
            message = message.decode()
        if message in ("PONG", "PING"):
            return
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            log.warning("dropping non-JSON market message: %.200s", message)
            return
        for raw in data if isinstance(data, list) else [data]:
            try:
                events = normalize(raw)
            except (KeyError, TypeError, ValueError):
                log.exception("failed to normalize market message: %.500s", raw)
                continue
            for event in events:
                await self.queue.put(event)
