"""Async wrapper around the synchronous ``py-clob-client``."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from py_clob_client.client import ClobClient as _PyClobClient
from py_clob_client.clob_types import ApiCreds, OrderArgs
from py_clob_client.clob_types import OrderType as _PyOrderType

from .types import OrderType, Side

log = logging.getLogger(__name__)

DEFAULT_HOST = "https://clob.polymarket.com"
POLYGON_CHAIN_ID = 137


class ClobClient:
    """Exposes ``place_order``, ``cancel_order``, ``cancel_all`` and ``get_order`` as
    coroutines; blocking HTTP calls run in a worker thread."""

    def __init__(self, client: _PyClobClient) -> None:
        self._client = client

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ClobClient:
        """Build a level-2 client from environment variables.

        Required: ``POLY_PRIVATE_KEY``. Optional: ``POLY_API_KEY``,
        ``POLY_API_SECRET``, ``POLY_PASSPHRASE`` (derived from the private key if
        any is missing), ``POLY_ADDRESS`` (funder/proxy wallet),
        ``POLY_SIGNATURE_TYPE`` (0 EOA, 1 email/Magic proxy, 2 browser-wallet proxy),
        ``POLY_CLOB_HOST``, ``POLY_CHAIN_ID``.
        """
        env = os.environ if env is None else env
        key = env.get("POLY_PRIVATE_KEY")
        if not key:
            raise RuntimeError("POLY_PRIVATE_KEY is not set")
        sig_type = env.get("POLY_SIGNATURE_TYPE")
        client = _PyClobClient(
            env.get("POLY_CLOB_HOST", DEFAULT_HOST),
            chain_id=int(env.get("POLY_CHAIN_ID", POLYGON_CHAIN_ID)),
            key=key,
            signature_type=int(sig_type) if sig_type else None,
            funder=env.get("POLY_ADDRESS") or None,
        )
        api_key, secret, passphrase = (
            env.get("POLY_API_KEY"),
            env.get("POLY_API_SECRET"),
            env.get("POLY_PASSPHRASE"),
        )
        if api_key and secret and passphrase:
            creds = ApiCreds(api_key=api_key, api_secret=secret, api_passphrase=passphrase)
        else:
            log.warning("POLY_API_KEY/POLY_API_SECRET/POLY_PASSPHRASE incomplete; deriving API creds")
            creds = client.create_or_derive_api_creds()
        client.set_api_creds(creds)
        return cls(client)

    async def place_order(
        self,
        token_id: str,
        side: Side,
        price: float,
        size: float,
        order_type: OrderType = OrderType.GTC,
        expiration: int | None = None,
    ) -> dict[str, Any]:
        def _place() -> dict[str, Any]:
            # The SDK rounds off-tick prices to the nearest tick, which can move a limit
            # past what the strategy asked for; reject instead.
            tick = Decimal(str(self._client.get_tick_size(token_id)))
            if Decimal(str(price)) % tick != 0:
                raise ValueError(f"price {price} is not a multiple of tick size {tick} for {token_id}")
            args = OrderArgs(
                token_id=token_id,
                price=price,
                size=size,
                side=Side(side).value,
                expiration=expiration or 0,
            )
            signed = self._client.create_order(args)
            return self._client.post_order(signed, getattr(_PyOrderType, OrderType(order_type).value))

        return await asyncio.to_thread(_place)

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self._client.cancel, order_id)

    async def cancel_all(self) -> dict[str, Any]:
        return await asyncio.to_thread(self._client.cancel_all)

    async def get_order(self, order_id: str) -> dict[str, Any]:
        return await asyncio.to_thread(self._client.get_order, order_id)
