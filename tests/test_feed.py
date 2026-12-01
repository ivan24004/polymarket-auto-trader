import asyncio
import json

from websockets.asyncio.server import serve

from auto_trader.feed import MarketFeed, normalize
from auto_trader.types import EventKind, PriceLevel

BOOK = {
    "event_type": "book",
    "asset_id": "tok1",
    "market": "0xabc",
    "bids": [{"price": "0.48", "size": "30"}, {"price": "0.50", "size": "10"}],
    "asks": [{"price": "0.55", "size": "5"}, {"price": "0.52", "size": "7"}],
    "timestamp": "1757908892351",
    "hash": "h",
}


def test_normalize_book_sorts_best_first():
    (ev,) = normalize(BOOK)
    assert ev.kind is EventKind.BOOK
    assert ev.token_id == "tok1" and ev.market == "0xabc"
    assert ev.bids == (PriceLevel(0.50, 10), PriceLevel(0.48, 30))
    assert ev.asks == (PriceLevel(0.52, 7), PriceLevel(0.55, 5))
    assert ev.timestamp == 1757908892.351


def test_normalize_price_change_groups_by_token():
    raw = {
        "event_type": "price_change",
        "market": "0xabc",
        "timestamp": "1000",
        "price_changes": [
            {
                "asset_id": "a",
                "price": "0.5",
                "size": "200",
                "side": "BUY",
                "best_bid": "0.5",
                "best_ask": "0.6",
            },
            {
                "asset_id": "b",
                "price": "0.4",
                "size": "0",
                "side": "SELL",
                "best_bid": "0.3",
                "best_ask": "0.45",
            },
        ],
    }
    a, b = normalize(raw)
    assert (a.token_id, a.bids, a.asks) == ("a", (PriceLevel(0.5, 200),), ())
    assert (b.token_id, b.bids, b.asks) == ("b", (), (PriceLevel(0.4, 0),))
    assert a.payload == {"best_bid": "0.5", "best_ask": "0.6"}


def test_normalize_legacy_price_change():
    raw = {
        "event_type": "price_change",
        "asset_id": "a",
        "timestamp": "1000",
        "changes": [{"price": "0.5", "size": "1", "side": "SELL"}],
    }
    (ev,) = normalize(raw)
    assert ev.asks == (PriceLevel(0.5, 1),)


def test_normalize_last_trade_and_tick_size():
    (trade,) = normalize(
        {
            "event_type": "last_trade_price",
            "asset_id": "a",
            "price": "0.47",
            "size": "12",
            "side": "BUY",
            "timestamp": "1000",
        }
    )
    assert trade.kind is EventKind.LAST_TRADE_PRICE and trade.payload["price"] == 0.47
    (tick,) = normalize(
        {
            "event_type": "tick_size_change",
            "asset_id": "a",
            "old_tick_size": "0.01",
            "new_tick_size": "0.001",
            "timestamp": "1000",
        }
    )
    assert tick.payload == {"old_tick_size": 0.01, "new_tick_size": 0.001}


def test_normalize_unknown_is_dropped():
    assert normalize({"event_type": "something_new"}) == []


async def test_feed_subscribes_and_enqueues():
    received = []

    async def handler(ws):
        received.append(json.loads(await ws.recv()))
        await ws.send(json.dumps([BOOK]))
        await ws.send("not json")
        await ws.send(json.dumps({"event_type": "book"}))  # malformed: no asset_id
        await ws.send(json.dumps({**BOOK, "asset_id": "tok2"}))
        await ws.wait_closed()

    async with serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        queue = asyncio.Queue()
        feed = MarketFeed(["tok1", "tok2"], queue, url=f"ws://127.0.0.1:{port}")
        task = asyncio.create_task(feed.run())
        try:
            first = await asyncio.wait_for(queue.get(), 5)
            second = await asyncio.wait_for(queue.get(), 5)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    assert received == [{"assets_ids": ["tok1", "tok2"], "type": "market"}]
    assert (first.token_id, second.token_id) == ("tok1", "tok2")
