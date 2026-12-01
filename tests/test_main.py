import pytest

from auto_trader.main import StrategyConfig, build_strategy, load_config
from auto_trader.strategy.examples import NoopStrategy


def test_load_config_and_build(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text(
        'dry_run = false\ntoken_ids = ["a", "b"]\n'
        '[[strategies]]\nclass = "auto_trader.strategy.examples:NoopStrategy"\nname = "n1"\n'
        '[[strategies]]\nclass = "auto_trader.strategy.examples:NoopStrategy"\n'
    )
    cfg = load_config(str(path))
    assert cfg.dry_run is False and cfg.token_ids == ["a", "b"]
    built = [build_strategy(s) for s in cfg.strategies]
    assert [type(s) for s in built] == [NoopStrategy, NoopStrategy]
    assert [s.name for s in built] == ["n1", "noop"]


def test_build_strategy_rejects_non_strategy():
    with pytest.raises(TypeError):
        build_strategy(StrategyConfig(cls="auto_trader.types:InsertOrder"))
    with pytest.raises(ValueError):
        build_strategy(StrategyConfig(cls="auto_trader.strategy.examples.NoopStrategy"))
