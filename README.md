# polymarket-auto-trader

Async Polymarket CLOB trading system:

```
MarketFeed (WebSocket) -> asyncio.Queue[InternalEvent] -> Dispatcher -> strategies
                                                              |
                         stamps strategy_id = strategy.name   v
                                                       ExecutionEngine.submit()
                                         validate -> CLOB (or dry-run) -> attribution DB -> structured log
```

| Module | Role |
| --- | --- |
| `auto_trader/types.py` | `InternalEvent`, `InsertOrder`, `CancelOrder`, `OrderMutation` |
| `auto_trader/feed.py` | Market-channel consumer (`wss://ws-subscriptions-clob.polymarket.com/ws/market`), normalization, PING keepalive, reconnect with backoff |
| `auto_trader/strategy/base.py` | `Strategy` ABC (`name`, `async on_event(event) -> list[OrderMutation]`) |
| `auto_trader/dispatcher.py` | Runs strategies per event, stamps `strategy_id`, forwards to the engine |
| `auto_trader/execution.py` | `ExecutionEngine.submit()`: the only path to the exchange |
| `auto_trader/attribution.py` | SQLite `order_id -> strategy_id` mapping |
| `auto_trader/clob_client.py` | Wrapper over Polymarket's unified SDK (`polymarket-client`) |
| `auto_trader/main.py` | Config loading and wiring |

## Setup

```bash
python3.12 -m venv .venv && . .venv/bin/activate   # Python >= 3.11
pip install -e '.[dev]'
cp config.example.toml config.toml   # add token_ids and strategies
python -m auto_trader.main --config config.toml          # dry_run from config
python -m auto_trader.main --config config.toml --live   # submit real orders
```

Live mode reads credentials from the environment:

| Variable | Required | Notes |
| --- | --- | --- |
| `POLY_PRIVATE_KEY` | yes | Signing key |
| `POLY_API_KEY`, `POLY_API_SECRET`, `POLY_PASSPHRASE` | no | L2 API creds; derived from the private key if any is missing |
| `POLY_ADDRESS` | no | Wallet to trade for; defaults to the signer's Deposit Wallet |
| `POLY_BUILDER_API_KEY`, `POLY_BUILDER_SECRET`, `POLY_BUILDER_PASSPHRASE` | no | Builder key; or use the Relayer key below. One is needed only to deploy a new Deposit Wallet |
| `POLY_RELAYER_API_KEY`, `POLY_RELAYER_ADDRESS` | no | Relayer key (alternative to the Builder key) |

## Writing a strategy

```python
from auto_trader.strategy.base import Strategy
from auto_trader.types import EventKind, InsertOrder, Side


class JoinBestBid(Strategy):
    name = "join_best_bid"

    async def on_event(self, event):
        if event.kind is EventKind.BOOK and event.bids:
            return [InsertOrder(event.token_id, Side.BUY, event.bids[0].price, size=5)]
        return []
```

Register it in `config.toml` as `class = "my_module:JoinBestBid"`. Leave `strategy_id` unset: the
dispatcher assigns it and drops mutations that already carry one.

## Execution rules

- Rejected before reaching the exchange: missing `strategy_id`, price outside (0, 1), size <= 0,
  unknown side/order type, cancels of unknown order IDs or of orders owned by another strategy.
- Every mutation produces one JSON log record on the `auto_trader.execution` logger
  (`strategy_id`, `action`, `mutation`, `result`, `order_id`, `error`, `ts`); the dict is also on
  `record.order_record`.
- `GTC`/`GTD` are limit orders (`GTD` needs `expiration` > now + 180s). `FOK`/`FAK` are market
  orders bounded by `price`: a BUY spends up to `price * size` USDC, a SELL sells `size` shares.
- Successful inserts (including dry-run ones, IDs prefixed `dry-`) are stored in `attribution_db`;
  look up the owner of a fill or cancel with `AttributionStore.strategy_for(order_id)`.

## Tests

```bash
pytest
ruff check . && ruff format --check .
```
