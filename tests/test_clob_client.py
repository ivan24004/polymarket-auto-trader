import pytest

from auto_trader import clob_client
from auto_trader.types import OrderType, Side


class FakePy:
    def __init__(self, host, chain_id=None, key=None, signature_type=None, funder=None):
        self.init = {
            "host": host,
            "chain_id": chain_id,
            "key": key,
            "signature_type": signature_type,
            "funder": funder,
        }
        self.creds = None
        self.derived = False
        self.posted = None

    def create_or_derive_api_creds(self):
        self.derived = True
        return "derived"

    def set_api_creds(self, creds):
        self.creds = creds

    def get_tick_size(self, token_id):
        return "0.01"

    def create_order(self, args):
        return ("signed", args)

    def post_order(self, signed, order_type):
        self.posted = (signed, order_type)
        return {"success": True, "orderID": "0x1"}

    def cancel(self, order_id):
        return {"canceled": [order_id]}


@pytest.fixture(autouse=True)
def fake_py(monkeypatch):
    monkeypatch.setattr(clob_client, "_PyClobClient", FakePy)


ENV = {
    "POLY_PRIVATE_KEY": "0xkey",
    "POLY_API_KEY": "k",
    "POLY_API_SECRET": "s",
    "POLY_PASSPHRASE": "p",
    "POLY_ADDRESS": "0xfunder",
    "POLY_SIGNATURE_TYPE": "2",
}


def test_from_env_uses_explicit_creds():
    c = clob_client.ClobClient.from_env(ENV)
    assert c._client.init == {
        "host": clob_client.DEFAULT_HOST,
        "chain_id": 137,
        "key": "0xkey",
        "signature_type": 2,
        "funder": "0xfunder",
    }
    assert c._client.creds.api_key == "k" and c._client.creds.api_passphrase == "p"
    assert not c._client.derived


def test_from_env_derives_when_incomplete():
    c = clob_client.ClobClient.from_env({"POLY_PRIVATE_KEY": "0xkey", "POLY_API_KEY": "k"})
    assert c._client.derived and c._client.creds == "derived"


def test_from_env_requires_private_key():
    with pytest.raises(RuntimeError):
        clob_client.ClobClient.from_env({})


async def test_place_and_cancel():
    c = clob_client.ClobClient.from_env(ENV)
    assert (await c.place_order("tok", Side.BUY, 0.5, 10, OrderType.GTD, 1900000000))["orderID"] == "0x1"
    (_, args), order_type = c._client.posted
    assert (args.token_id, args.side, args.price, args.size, args.expiration, order_type) == (
        "tok",
        "BUY",
        0.5,
        10,
        1900000000,
        "GTD",
    )
    assert await c.cancel_order("0x1") == {"canceled": ["0x1"]}


async def test_place_rejects_off_tick_price():
    c = clob_client.ClobClient.from_env(ENV)
    with pytest.raises(ValueError, match="tick size"):
        await c.place_order("tok", Side.BUY, 0.555, 10)
    assert c._client.posted is None
