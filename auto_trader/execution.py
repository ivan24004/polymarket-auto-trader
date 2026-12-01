"""Single entry point for all order mutations: validate, submit, attribute, log."""

from __future__ import annotations

import asyncio
import dataclasses
import enum
import json
import logging
import math
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Protocol

from .attribution import AttributionStore
from .types import CancelOrder, InsertOrder, OrderMutation, OrderType, Side

log = logging.getLogger(__name__)

# The CLOB rejects GTD orders expiring less than a minute out.
GTD_MIN_LIFETIME_S = 60


class OrderClient(Protocol):
    async def place_order(
        self,
        token_id: str,
        side: Side,
        price: float,
        size: float,
        order_type: OrderType,
        expiration: int | None = None,
    ) -> dict[str, Any]: ...

    async def cancel_order(self, order_id: str) -> dict[str, Any]: ...


class Result(str, enum.Enum):
    ACCEPTED = "accepted"
    DRY_RUN = "dry_run"
    REJECTED = "rejected"
    ERROR = "error"


@dataclasses.dataclass(frozen=True)
class ExecutionResult:
    result: Result
    order_id: str | None = None
    error: str | None = None


class ValidationError(ValueError):
    pass


class ExecutionEngine:
    def __init__(
        self,
        store: AttributionStore,
        client: OrderClient | None = None,
        dry_run: bool = True,
    ) -> None:
        if not dry_run and client is None:
            raise ValueError("a CLOB client is required when dry_run is False")
        self.store = store
        self.client = client
        self.dry_run = dry_run
        self._lock = asyncio.Lock()

    async def submit(self, mutation: OrderMutation) -> ExecutionResult:
        # An exchange call can't be recalled once sent, so finish (and record) it even if
        # the caller is cancelled mid-flight; cancellation is re-raised afterwards.
        task = asyncio.ensure_future(self._submit(mutation))
        cancelled = False
        while True:
            try:
                result = await asyncio.shield(task)
                break
            except asyncio.CancelledError:
                if task.done():
                    raise
                cancelled = True
        if cancelled:
            raise asyncio.CancelledError
        return result

    async def _submit(self, mutation: OrderMutation) -> ExecutionResult:
        async with self._lock:
            try:
                mutation = self._validate(mutation)
            except ValidationError as exc:
                outcome = ExecutionResult(Result.REJECTED, error=str(exc))
            else:
                try:
                    if isinstance(mutation, InsertOrder):
                        outcome = await self._insert(mutation)
                    else:
                        outcome = await self._cancel(mutation)
                except Exception as exc:  # exchange/network failure
                    log.debug("submit failed", exc_info=True)
                    outcome = ExecutionResult(Result.ERROR, error=f"{type(exc).__name__}: {exc}")
            self._emit(mutation, outcome)
            return outcome

    def _validate(self, m: OrderMutation) -> OrderMutation:
        if not isinstance(m, (InsertOrder, CancelOrder)):
            raise ValidationError(f"unsupported mutation type {type(m).__name__}")
        if not m.strategy_id:
            raise ValidationError("missing strategy_id")
        if isinstance(m, CancelOrder):
            if not m.order_id:
                raise ValidationError("missing order_id")
            owner = self.store.strategy_for(m.order_id)
            if owner is None:
                raise ValidationError(f"unknown order_id {m.order_id}")
            if owner != m.strategy_id:
                raise ValidationError(f"order {m.order_id} belongs to strategy {owner}")
            return m
        if not m.token_id:
            raise ValidationError("missing token_id")
        try:
            side, order_type = Side(m.side), OrderType(m.order_type)
        except ValueError as exc:
            raise ValidationError(str(exc)) from None
        if not (isinstance(m.price, (int, float)) and math.isfinite(m.price) and 0 < m.price < 1):
            raise ValidationError(f"price {m.price!r} must be in (0, 1)")
        if not (isinstance(m.size, (int, float)) and math.isfinite(m.size) and m.size > 0):
            raise ValidationError(f"size {m.size!r} must be > 0")
        if order_type is OrderType.GTD:
            min_expiration = time.time() + GTD_MIN_LIFETIME_S
            if not isinstance(m.expiration, int) or m.expiration <= min_expiration:
                raise ValidationError(
                    f"GTD expiration {m.expiration!r} must be an epoch second > now + {GTD_MIN_LIFETIME_S}s"
                )
        elif m.expiration:
            raise ValidationError(f"expiration is only valid for GTD orders, not {order_type.value}")
        return dataclasses.replace(m, side=side, order_type=order_type)

    async def _insert(self, m: InsertOrder) -> ExecutionResult:
        if self.dry_run:
            order_id = f"dry-{uuid.uuid4().hex}"
            self.store.record(order_id, m, dry_run=True)
            return ExecutionResult(Result.DRY_RUN, order_id=order_id)
        resp = await self.client.place_order(m.token_id, m.side, m.price, m.size, m.order_type, m.expiration)
        order_id = resp.get("orderID") or resp.get("orderId")
        if not resp.get("success", bool(order_id)) or not order_id:
            return ExecutionResult(Result.ERROR, order_id=order_id, error=resp.get("errorMsg") or str(resp))
        try:
            self.store.record(order_id, m, dry_run=False)
        except Exception as exc:
            log.critical("order %s is live but attribution write failed", order_id, exc_info=True)
            return ExecutionResult(
                Result.ERROR, order_id=order_id, error=f"order placed; attribution write failed: {exc}"
            )
        return ExecutionResult(Result.ACCEPTED, order_id=order_id)

    async def _cancel(self, m: CancelOrder) -> ExecutionResult:
        if self.dry_run:
            self.store.mark(m.order_id, "cancelled")
            return ExecutionResult(Result.DRY_RUN, order_id=m.order_id)
        resp = await self.client.cancel_order(m.order_id)
        if m.order_id in (resp.get("canceled") or ()):
            self.store.mark(m.order_id, "cancelled")
            return ExecutionResult(Result.ACCEPTED, order_id=m.order_id)
        reason = (resp.get("not_canceled") or {}).get(m.order_id) or str(resp)
        return ExecutionResult(Result.ERROR, order_id=m.order_id, error=reason)

    def _emit(self, m: OrderMutation, outcome: ExecutionResult) -> None:
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "epoch": time.time(),
            "strategy_id": getattr(m, "strategy_id", None),
            "action": "insert" if isinstance(m, InsertOrder) else "cancel",
            "mutation": _fields(m),
            "result": outcome.result.value,
            "order_id": outcome.order_id,
            "error": outcome.error,
            "dry_run": self.dry_run,
        }
        level = {
            Result.ACCEPTED: logging.INFO,
            Result.DRY_RUN: logging.INFO,
            Result.REJECTED: logging.WARNING,
            Result.ERROR: logging.ERROR,
        }[outcome.result]
        log.log(level, json.dumps(record, default=str), extra={"order_record": record})


def _fields(m: Any) -> dict[str, Any]:
    if not dataclasses.is_dataclass(m):
        return {"repr": repr(m)}
    return {
        k: (v.value if isinstance(v, enum.Enum) else v)
        for k, v in dataclasses.asdict(m).items()
        if k != "strategy_id"
    }
