"""Thin async wrapper around Polymarket's unified SDK (``polymarket-client``)."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from polymarket import AsyncSecureClient
from polymarket.auth import ApiKey, BuilderApiKey, RelayerApiKey
from polymarket.models.clob.api_key import ApiKeyCreds
from polymarket.models.clob.order_response import AcceptedOrder

from .types import OrderType, Side

log = logging.getLogger(__name__)


class ClobClient:
    """Exposes ``place_order``, ``cancel_order``, ``cancel_all`` and ``get_order``.

    Responses are plain dicts so the engine is independent of SDK model types:
    ``place_order`` -> ``{"success", "orderID", "status", "errorMsg"}``;
    cancels -> ``{"canceled": [...], "not_canceled": {order_id: reason}}``.
    """

    def __init__(self, client: AsyncSecureClient) -> None:
        self._client = client

    @classmethod
    async def from_env(cls, env: Mapping[str, str] | None = None) -> ClobClient:
        """Build an authenticated client from environment variables.

        Required: ``POLY_PRIVATE_KEY``. Optional: ``POLY_ADDRESS`` (wallet to trade
        for; defaults to the signer's Deposit Wallet) and ``POLY_API_KEY``,
        ``POLY_API_SECRET``, ``POLY_PASSPHRASE`` (derived from the private key if
        any is missing). Deploying a new Deposit Wallet (no ``POLY_ADDRESS`` and none
        deployed yet) also needs a Builder key (``POLY_BUILDER_API_KEY``,
        ``POLY_BUILDER_SECRET``, ``POLY_BUILDER_PASSPHRASE``) or a Relayer key
        (``POLY_RELAYER_API_KEY``, ``POLY_RELAYER_ADDRESS``).
        """
        env = os.environ if env is None else env
        key = env.get("POLY_PRIVATE_KEY")
        if not key:
            raise RuntimeError("POLY_PRIVATE_KEY is not set")
        api_key, secret, passphrase = (
            env.get("POLY_API_KEY"),
            env.get("POLY_API_SECRET"),
            env.get("POLY_PASSPHRASE"),
        )
        creds = None
        if api_key and secret and passphrase:
            creds = ApiKeyCreds(key=api_key, secret=secret, passphrase=passphrase)
        else:
            log.warning("POLY_API_KEY/POLY_API_SECRET/POLY_PASSPHRASE incomplete; deriving API creds")
        client = await AsyncSecureClient.create(
            private_key=key,
            wallet=env.get("POLY_ADDRESS") or None,
            credentials=creds,
            api_key=_wallet_api_key(env),
        )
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
        """GTC/GTD become limit orders. FOK/FAK become market orders bounded by
        ``price``: a BUY spends up to ``price * size`` USDC including fees, a SELL sells ``size`` shares.
        The SDK rejects prices that are not a multiple of the market's tick size."""
        side_s, order_type = Side(side).value, OrderType(order_type)
        px, qty = Decimal(str(price)), Decimal(str(size))
        if order_type in (OrderType.GTC, OrderType.GTD):
            resp = await self._client.place_limit_order(
                token_id=token_id,
                side=side_s,
                price=px,
                size=qty,
                expiration=expiration if order_type is OrderType.GTD else None,
            )
        elif side_s == Side.BUY.value:
            resp = await self._client.place_market_order(
                token_id=token_id,
                side="BUY",
                amount=px * qty,
                max_spend=px * qty,
                max_price=px,
                order_type=order_type.value,
            )
        else:
            resp = await self._client.place_market_order(
                token_id=token_id,
                side="SELL",
                shares=qty,
                min_price=px,
                order_type=order_type.value,
            )
        if isinstance(resp, AcceptedOrder):
            return {"success": True, "orderID": resp.order_id, "status": resp.status, "errorMsg": None}
        return {"success": False, "orderID": None, "status": resp.code, "errorMsg": resp.message}

    async def cancel_order(self, order_id: str) -> dict[str, Any]:
        return _cancel_dict(await self._client.cancel_order(order_id=order_id))

    async def cancel_all(self) -> dict[str, Any]:
        return _cancel_dict(await self._client.cancel_all())

    async def get_order(self, order_id: str) -> dict[str, Any]:
        return (await self._client.get_order(order_id=order_id)).model_dump(mode="json")

    async def close(self) -> None:
        await self._client.close()


def _wallet_api_key(env: Mapping[str, str]) -> ApiKey | None:
    builder = [env.get(f"POLY_BUILDER_{n}") for n in ("API_KEY", "SECRET", "PASSPHRASE")]
    if all(builder):
        return BuilderApiKey(key=builder[0], secret=builder[1], passphrase=builder[2])
    relayer_key, relayer_addr = env.get("POLY_RELAYER_API_KEY"), env.get("POLY_RELAYER_ADDRESS")
    if relayer_key and relayer_addr:
        return RelayerApiKey(key=relayer_key, address=relayer_addr)
    return None


def _cancel_dict(resp: Any) -> dict[str, Any]:
    return {"canceled": list(resp.canceled), "not_canceled": dict(resp.not_canceled)}
