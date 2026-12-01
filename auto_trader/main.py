"""Entry point: wires feed -> queue -> dispatcher -> execution engine."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import logging
import signal
import sys
from dataclasses import dataclass, field
from typing import Any

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

from .attribution import AttributionStore
from .dispatcher import Dispatcher
from .execution import ExecutionEngine
from .feed import MARKET_WS_URL, MarketFeed
from .strategy.base import Strategy
from .types import InternalEvent

log = logging.getLogger("auto_trader")


@dataclass
class StrategyConfig:
    cls: str
    name: str | None = None
    params: dict[str, Any] = field(default_factory=dict)


@dataclass
class Config:
    token_ids: list[str]
    strategies: list[StrategyConfig]
    dry_run: bool = True
    attribution_db: str = "orders.db"
    ws_url: str = MARKET_WS_URL
    queue_maxsize: int = 10_000
    log_level: str = "INFO"


def load_config(path: str) -> Config:
    with open(path, "rb") as f:
        raw = tomllib.load(f)
    strategies = [
        StrategyConfig(cls=s["class"], name=s.get("name"), params=dict(s.get("params", {})))
        for s in raw.pop("strategies", [])
    ]
    return Config(strategies=strategies, **raw)


def build_strategy(spec: StrategyConfig) -> Strategy:
    module_name, _, attr = spec.cls.partition(":")
    if not attr:
        raise ValueError(f"strategy class must be 'module:Class', got {spec.cls!r}")
    cls = getattr(importlib.import_module(module_name), attr)
    if not (isinstance(cls, type) and issubclass(cls, Strategy)):
        raise TypeError(f"{spec.cls} is not a Strategy subclass")
    return cls(name=spec.name, **spec.params) if spec.name else cls(**spec.params)


async def run(config: Config) -> None:
    strategies = [build_strategy(s) for s in config.strategies]
    if not strategies:
        raise ValueError("no strategies configured")

    client = None
    if not config.dry_run:
        from .clob_client import ClobClient

        client = ClobClient.from_env()

    store = AttributionStore(config.attribution_db)
    engine = ExecutionEngine(store, client=client, dry_run=config.dry_run)
    queue: asyncio.Queue[InternalEvent] = asyncio.Queue(maxsize=config.queue_maxsize)
    feed = MarketFeed(config.token_ids, queue, url=config.ws_url)
    dispatcher = Dispatcher(queue, strategies, engine)

    log.info(
        "starting: dry_run=%s strategies=%s tokens=%d",
        config.dry_run,
        [s.name for s in strategies],
        len(config.token_ids),
    )
    tasks = [
        asyncio.create_task(feed.run(), name="feed"),
        asyncio.create_task(dispatcher.run(), name="dispatcher"),
    ]
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: [t.cancel() for t in tasks])
        except NotImplementedError:  # pragma: no cover (Windows)
            pass
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
        for task in done:
            if not task.cancelled() and task.exception():
                raise task.exception()
    except asyncio.CancelledError:
        pass
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        store.close()
        log.info("stopped")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Polymarket async auto-trader")
    parser.add_argument("--config", default="config.toml")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        dest="dry_run",
        action="store_true",
        default=None,
        help="log mutations instead of submitting (overrides config)",
    )
    mode.add_argument(
        "--live",
        dest="dry_run",
        action="store_false",
        help="submit orders to the exchange (overrides config)",
    )
    args = parser.parse_args(argv)

    config = load_config(args.config)
    if args.dry_run is not None:
        config.dry_run = args.dry_run
    logging.basicConfig(
        level=config.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run(config))


if __name__ == "__main__":
    main()
