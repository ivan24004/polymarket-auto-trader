from auto_trader.attribution import AttributionStore
from auto_trader.types import InsertOrder, Side


def test_mapping_persists_across_reopen(tmp_path):
    path = str(tmp_path / "orders.db")
    store = AttributionStore(path)
    store.record("0x1", InsertOrder("tok", Side.BUY, 0.5, 1, strategy_id="s1"), dry_run=False)
    store.close()
    reopened = AttributionStore(path)
    assert reopened.strategy_for("0x1") == "s1"
    assert reopened.strategy_for("0x2") is None
    reopened.close()
