import json
import math
import statistics
from graphlib import CycleError

import pytest

from quantstream.factors import FactorEngine, FactorRegistry


def candle(c, volume):
    return dict(close=c, volume=volume, amount=c*volume, buy_volume=volume*.75,
                sell_volume=volume*.25, event_count=10, interval_min=1)


def test_rolling_numerical_and_snapshot():
    bars = [candle(95000 + (31*i % 17)*0.1, 1 + i % 13) for i in range(230)]
    engine = FactorEngine()
    for i, bar in enumerate(bars):
        state = json.loads(json.dumps(engine.snapshot()))
        result = engine.update(bar)
        assert len(result) == 20
        assert result == FactorEngine.restore(state).update(bar)
        assert result["imbalance"] == .5
        assert result["intensity"] == 10/60
        if i < 19:
            assert result["sma"] is result["std"] is result["ema"] is None
            continue
        closes = [b["close"] for b in bars[i-19:i+1]]
        assert result["sma"] == pytest.approx(statistics.mean(closes))
        assert result["std"] == pytest.approx(statistics.pstdev(closes), abs=1e-9)
        assert result["maximum"] == max(closes)
        assert result["minimum"] == min(closes)
        if i == 19:
            assert result["rv"] is result["correlation"] is result["amihud"] is None
            continue
        returns = [bars[j]["close"]/bars[j-1]["close"]-1 for j in range(i-19, i+1)]
        volumes = [b["volume"] for b in bars[i-19:i+1]]
        assert result["correlation"] == pytest.approx(statistics.correlation(returns, volumes))
        assert result["rv"] == pytest.approx(math.sqrt(sum(math.log1p(r)**2 for r in returns)))


def test_flat_zero_volume_and_invalid():
    engine = FactorEngine()
    for _ in range(21):
        result = engine.update(candle(100, 0))
    assert result["std"] == result["ret"] == result["rv"] == 0
    for key in ("correlation", "rolling_vwap", "volume_ratio", "buy_ratio", "zscore", "amihud"):
        assert result[key] is None
    state = engine.snapshot()
    with pytest.raises(ValueError):
        engine.update(candle(float("nan"), 1))
    assert engine.snapshot() == state


def test_dependencies():
    reg = FactorRegistry()
    reg.register("second", ["first"], abs)
    with pytest.raises(ValueError):
        reg.compile([])
    reg.register("first", ["x"], abs)
    assert [k for k, *_ in reg.compile(["x"])] == ["first", "second"]
    cycle = FactorRegistry()
    cycle.register("a", ["b"], abs)
    cycle.register("b", ["a"], abs)
    with pytest.raises(CycleError):
        cycle.compile([])
