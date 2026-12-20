"""Streaming factors for one ordered series of closed candles.

Use a separate engine per symbol and interval. A snapshot stores a bounded
history of contributions and the recursive EMA, so restoring needs no feed.
"""
from __future__ import annotations

import math
from collections import deque
from decimal import Decimal, localcontext
from graphlib import TopologicalSorter
from typing import Callable


def ratio(x, y):
    return None if x is None or not y else x / y


def relative(x, y):
    return None if not y else x / y - 1


def correlation(s):
    # Center the pair sums algebraically with high precision (minute
    # returns can be extremely small relative to traded volume).
    xx = s["rr"] * s["n"] - s["r"] ** 2
    yy = s["vv"] * s["n"] - s["v"] ** 2
    xy = s["rv"] * s["n"] - s["r"] * s["v"]
    if xx <= 0 or yy <= 0:
        return None
    return max(-1.0, min(1.0, float(xy) / math.sqrt(float(xx * yy))))


class FactorRegistry:
    """Each dependency is computed once per bar, including hidden inputs."""

    def __init__(self):
        self.nodes: dict[str, tuple[tuple[str, ...], Callable]] = {}

    def register(self, name, inputs, compute):
        if name in self.nodes:
            raise ValueError(f"Duplicate factor {name}")
        self.nodes[name] = (tuple(inputs), compute)

    def compile(self, sources):
        nodes = set(self.nodes)
        if nodes.intersection(sources):
            raise ValueError("Factor and source names overlap")
        graph = {}
        for name, (inputs, _) in self.nodes.items():
            missing = set(inputs) - nodes - set(sources)
            if missing:
                raise ValueError(f"{name} has unknown dependencies {missing}")
            graph[name] = nodes.intersection(inputs)
        return tuple((name, *self.nodes[name])
                     for name in TopologicalSorter(graph).static_order())


def _build_plan():
    registry = FactorRegistry()
    add = registry.register
    add("ret", ["price", "previous"], relative)
    add("log_ret", ["price", "previous"], lambda c, p: math.log(c / p) if p else None)
    add("sma", ["bars"], lambda b: float(b["c"] / b["n"]) if b else None)
    add("ema", ["bars", "recursive"], lambda b, e: e if b else None)
    add("momentum", ["price", "lag"], relative)
    add("deviation", ["price", "sma"], relative)
    add("std", ["bars"], lambda b: math.sqrt(max(0, b["cc"] * b["n"] - b["c"] ** 2))
        / b["n"] if b else None)
    add("rv", ["pairs"], lambda p: math.sqrt(p["ll"]) if p else None)
    add("maximum", ["bars", "high"], lambda b, h: h if b else None)
    add("minimum", ["bars", "low"], lambda b, l: l if b else None)
    add("zscore", ["price", "sma", "std"], lambda c, m, s: (c - m) / s if s else None)
    add("correlation", ["pairs"], lambda p: correlation(p) if p else None)
    add("rolling_vwap", ["bars"], lambda b: float(b["a"] / b["v"]) if b and b["v"] else None)
    add("vwap_deviation", ["price", "rolling_vwap"], relative)
    add("volume_ratio", ["volume", "bars"],
        lambda v, b: ratio(v * b["n"], float(b["v"])) if b else None)
    add("intensity", ["count", "seconds"], ratio)
    add("buy_ratio", ["buy", "volume"], ratio)
    add("imbalance", ["buy", "sell", "volume"], lambda b, s, v: ratio(b - s, v))
    add("avg_size", ["volume", "count"], ratio)
    add("amihud", ["pairs"], lambda p: float(p["ill"] / p["n"]) if p and not p["bad"] else None)
    return registry.compile({"price", "previous", "bars", "pairs", "recursive", "lag",
                             "high", "low", "volume", "count", "seconds", "buy", "sell"})


_PLAN = _build_plan()
FACTOR_NAMES = tuple(name for name, *_ in _PLAN)


class RollingSums:
    def __init__(self, size):
        self.size = size
        self.rows = deque()
        self.totals = {}

    def append(self, **values):
        expired = self.rows.popleft() if len(self.rows) == self.size else {}
        self.rows.append(values)
        for key, value in values.items():
            self.totals[key] = self.totals.get(key, 0) - expired.get(key, 0) + value
        if len(self.rows) == self.size:
            return self.totals
        return None


class FactorEngine:
    def __init__(self, window=20):
        if type(window) is not int or window < 2:
            raise ValueError("window must be an integer >= 2")
        self.window = window
        self.bars = RollingSums(window)
        self.pairs = RollingSums(window)
        self.highs = deque()
        self.lows = deque()
        self.history = deque(maxlen=window + 1)
        self.ema = None
        self.index = 0

    def update(self, bar: dict) -> dict[str, float | None]:
        c, v, a, buy, sell, count, interval = (float(bar[k]) for k in (
            "close", "volume", "amount", "buy_volume", "sell_volume",
            "event_count", "interval_min"))
        if (not all(map(math.isfinite, (c, v, a, buy, sell, count, interval)))
                or min(c, interval) <= 0 or min(v, a, buy, sell, count) < 0):
            raise ValueError("Invalid candle")
        with localcontext() as ctx:
            ctx.prec = 64
            data = self._push(c, v, a)
            data.update(volume=v, buy=buy, sell=sell, count=count, seconds=60 * interval)
            for name, inputs, compute in _PLAN:
                data[name] = compute(*(data[key] for key in inputs))
            return {name: data[name] for name in FACTOR_NAMES}

    def _push(self, c, v, a):
        previous = self.history[-1][0] if self.history else None
        lag = self.history[-self.window][0] if len(self.history) >= self.window else None
        self.history.append((c, v, a))
        self.index += 1
        for queue, sign in ((self.highs, 1), (self.lows, -1)):
            while queue and queue[0][0] <= self.index - self.window:
                queue.popleft()
            while queue and sign * queue[-1][1] <= sign * c:
                queue.pop()
            queue.append((self.index, c))
        if self.ema is None:
            self.ema = c
        else:
            self.ema += 2 / (self.window + 1) * (c - self.ema)
        price, vol, amount = (Decimal(str(x)) for x in (c, v, a))
        bars = self.bars.append(n=1, c=price, cc=price * price, v=vol, a=amount)
        pairs = None
        if previous is not None:
            r = Decimal(str(c / previous - 1))
            lr = Decimal(str(math.log(c / previous)))
            pairs = self.pairs.append(n=1, r=r, rr=r*r, v=vol, vv=vol*vol,
                                      rv=r*vol, ll=lr*lr, bad=int(not amount),
                                      ill=abs(r)/amount if amount else Decimal(0))
        return dict(price=c, previous=previous, lag=lag, recursive=self.ema,
                    bars=bars, pairs=pairs, high=self.highs[0][1], low=self.lows[0][1])

    def snapshot(self) -> dict:
        return dict(version=1, window=self.window, ema=self.ema,
                    history=[list(row) for row in self.history])

    @classmethod
    def restore(cls, snapshot: dict) -> FactorEngine:
        if snapshot["version"] != 1:
            raise ValueError("Incompatible factor snapshot")
        engine = cls(snapshot["window"])
        with localcontext() as ctx:
            ctx.prec = 64
            for row in snapshot["history"]:
                engine._push(*row)
        engine.ema = snapshot["ema"]
        return engine
