from decimal import Decimal
from types import SimpleNamespace

import pytest
from polymarket.models.clob.order_response import AcceptedOrder, RejectedOrder

from auto_trader import clob_client
from auto_trader.types import OrderType, Side


class FakeSdk:
    created = None

    def __init__(self):
        self.calls = []
        self.response = AcceptedOrder(
            order_id="0x1",
            status="live",
            making_amount=0,
            taking_amount=0,
            trade_ids=(),
            transactions_hashes=(),
        )

    @classmethod
    async def create(cls, **kwargs):
        inst = cls()
        inst.create_kwargs = kwargs
        cls.created = inst
        return inst

    async def place_limit_order(self, **kwargs):
        self.calls.append(("limit", kwargs))
        return self.response

    async def place_market_order(self, **kwargs):
        self.calls.append(("market", kwargs))
        return self.response

    async def cancel_order(self, *, order_id):
        return SimpleNamespace(canceled=(order_id,), not_canceled={})

    async def cancel_all(self):
        return SimpleNamespace(canceled=(), not_canceled={"0x9": "already filled"})


@pytest.fixture(autouse=True)
def fake_sdk(monkeypatch):
    monkeypatch.setattr(clob_client, "AsyncSecureClient", FakeSdk)


ENV = {
    "POLY_PRIVATE_KEY": "0xkey",
    "POLY_API_KEY": "k",
    "POLY_API_SECRET": "s",
    "POLY_PASSPHRASE": "p",
    "POLY_ADDRESS": "0xwallet",
}


async def test_from_env_uses_explicit_creds():
    c = await clob_client.ClobClient.from_env(ENV)
    kwargs = c._client.create_kwargs
    assert kwargs["private_key"] == "0xkey" and kwargs["wallet"] == "0xwallet"
    creds = kwargs["credentials"]
    assert (creds.key, creds.secret, creds.passphrase) == ("k", "s", "p")


async def test_from_env_derives_when_incomplete():
    c = await clob_client.ClobClient.from_env({"POLY_PRIVATE_KEY": "0xkey", "POLY_API_KEY": "k"})
    assert c._client.create_kwargs["credentials"] is None
    assert c._client.create_kwargs["wallet"] is None


async def test_from_env_wallet_api_keys():
    c = await clob_client.ClobClient.from_env(ENV)
    assert c._client.create_kwargs["api_key"] is None
    env = {**ENV, "POLY_BUILDER_API_KEY": "bk", "POLY_BUILDER_SECRET": "bs", "POLY_BUILDER_PASSPHRASE": "bp"}
    c = await clob_client.ClobClient.from_env(env)
    assert isinstance(c._client.create_kwargs["api_key"], clob_client.BuilderApiKey)
    addr = "0x" + "11" * 20
    env = {**ENV, "POLY_RELAYER_API_KEY": "rk", "POLY_RELAYER_ADDRESS": addr}
    c = await clob_client.ClobClient.from_env(env)
    api_key = c._client.create_kwargs["api_key"]
    assert isinstance(api_key, clob_client.RelayerApiKey) and api_key.address.lower() == addr


async def test_from_env_requires_private_key():
    with pytest.raises(RuntimeError):
        await clob_client.ClobClient.from_env({})


async def test_limit_orders():
    c = await clob_client.ClobClient.from_env(ENV)
    assert await c.place_order("tok", Side.BUY, 0.5, 10) == {
        "success": True,
        "orderID": "0x1",
        "status": "live",
        "errorMsg": None,
    }
    await c.place_order("tok", Side.SELL, 0.5, 10, OrderType.GTD, 1900000000)
    (_, gtc), (_, gtd) = c._client.calls
    assert gtc == {
        "token_id": "tok",
        "side": "BUY",
        "price": Decimal("0.5"),
        "size": Decimal("10"),
        "expiration": None,
    }
    assert gtd["side"] == "SELL" and gtd["expiration"] == 1900000000


async def test_fok_fak_become_bounded_market_orders():
    c = await clob_client.ClobClient.from_env(ENV)
    await c.place_order("tok", Side.BUY, 0.4, 10, OrderType.FOK)
    await c.place_order("tok", Side.SELL, 0.6, 5, OrderType.FAK)
    (k1, buy), (k2, sell) = c._client.calls
    assert k1 == k2 == "market"
    assert (buy["side"], buy["amount"], buy["max_spend"], buy["max_price"], buy["order_type"]) == (
        "BUY",
        Decimal("4.0"),
        Decimal("4.0"),
        Decimal("0.4"),
        "FOK",
    )
    assert (sell["side"], sell["shares"], sell["min_price"], sell["order_type"]) == (
        "SELL",
        Decimal("5"),
        Decimal("0.6"),
        "FAK",
    )


async def test_rejected_order_and_cancels():
    c = await clob_client.ClobClient.from_env(ENV)
    c._client.response = RejectedOrder(code=_any_code(), message="not enough balance")
    resp = await c.place_order("tok", Side.BUY, 0.5, 10)
    assert resp["success"] is False and resp["errorMsg"] == "not enough balance" and resp["orderID"] is None
    assert await c.cancel_order("0x1") == {"canceled": ["0x1"], "not_canceled": {}}
    assert await c.cancel_all() == {"canceled": [], "not_canceled": {"0x9": "already filled"}}


def _any_code():
    from typing import get_args

    from polymarket.models.clob.order_response import OrderResponseErrorCode

    args = get_args(OrderResponseErrorCode)
    return args[0] if args else next(iter(OrderResponseErrorCode))
