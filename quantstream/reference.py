"""Independent batch oracle for BTCUSDT trades, bars and closed-window factors."""

from math import isfinite
from pathlib import Path

import numpy as np
import polars as pl

WINDOW = 20
KEY = ("symbol", "interval_min", "ts_ms")
SCALES = {
    "open": 10, "high": 10, "low": 10, "close": 10,
    "volume": 1000, "buy_volume": 1000, "sell_volume": 1000,
    "amount": 10000, "event_count": 1,
}


def _aggregate(path: Path, duration_ms: int) -> pl.DataFrame:
    data = pl.read_parquet(path, columns=["ts_ms", "price", "qty", "is_buyer_maker"])
    if not data["ts_ms"].is_sorted():
        data = data.sort("ts_ms", maintain_order=True)
    ticks = (pl.col("price") * 10).round().cast(pl.Int64)
    units = (pl.col("qty") * 1000).round().cast(pl.Int64)
    return (
        data.select(
            (pl.col("ts_ms") // duration_ms * duration_ms).alias("ts_ms"),
            ticks.alias("ticks"), units.alias("units"), "is_buyer_maker",
        )
        .group_by("ts_ms", maintain_order=True)
        .agg(
            pl.col("ticks").first().alias("open"),
            pl.col("ticks").max().alias("high"),
            pl.col("ticks").min().alias("low"),
            pl.col("ticks").last().alias("close"),
            pl.col("units").sum().alias("volume"),
            (pl.col("units") * pl.col("ticks")).sum().alias("amount"),
            pl.col("units").filter(~pl.col("is_buyer_maker")).sum().alias("buy_volume"),
            pl.col("units").filter(pl.col("is_buyer_maker")).sum().alias("sell_volume"),
            pl.len().alias("event_count"),
        )
    )


def _divide(numerator: pl.Expr, denominator: pl.Expr) -> pl.Expr:
    return pl.when(denominator != 0).then(numerator / denominator)


def _statistics(bars: pl.DataFrame) -> tuple[pl.Series, pl.Series]:
    # Recompute from each full window to keep the oracle independent of rolling state.
    std = np.full(bars.height, np.nan)
    corr = np.full(bars.height, np.nan)
    if bars.height >= WINDOW:
        def centered(column):
            windows = np.lib.stride_tricks.sliding_window_view(bars[column].to_numpy(), WINDOW)
            shifted = windows - windows[:, :1]
            return shifted - shifted.mean(axis=1, keepdims=True)

        std[WINDOW-1:] = np.sqrt(np.mean(centered("close") ** 2, axis=1))
        ret, vol = centered("ret"), centered("volume")
        denom = np.linalg.norm(ret, axis=1) * np.linalg.norm(vol, axis=1)
        np.divide((ret * vol).sum(axis=1), denom, out=corr[WINDOW-1:], where=denom > 0)
    return pl.Series("std", std, nan_to_null=True), pl.Series("correlation", corr, nan_to_null=True)


def reference(files: list[Path], interval_min: int) -> pl.DataFrame:
    """Read chronologically named files in order. Keep original order within each timestamp."""
    if not files or interval_min <= 0:
        raise ValueError("Expected input files and a positive interval")
    batches = [_aggregate(path, interval_min * 60_000) for path in sorted(files)]
    bars = (
        pl.concat(batches).group_by("ts_ms").agg(
            pl.col("open").first(), pl.col("high").max(),
            pl.col("low").min(), pl.col("close").last(),
            pl.col("volume", "amount", "buy_volume", "sell_volume", "event_count").sum(),
        ).sort("ts_ms")
    )
    bars = bars.select(
        "ts_ms", pl.lit(interval_min).alias("interval_min"), pl.lit("BTCUSDT").alias("symbol"),
        *[pl.Series(name, bars[name].to_numpy() / scale) if scale > 1 else pl.col(name)
          for name, scale in SCALES.items()],
    )
    c, v, a = pl.col("close"), pl.col("volume"), pl.col("amount")
    buy, sell, count = pl.col("buy_volume"), pl.col("sell_volume"), pl.col("event_count")
    bars = bars.with_columns(
        _divide(a, v).alias("vwap"),
        (_divide(c, c.shift(1)) - 1).alias("ret"),
        _divide(c, c.shift(1)).log().alias("log_ret"),
        c.rolling_mean(WINDOW).alias("sma"),
        c.ewm_mean(span=WINDOW, adjust=False, min_samples=WINDOW).alias("ema"),
        (_divide(c, c.shift(WINDOW)) - 1).alias("momentum"),
        c.rolling_max(WINDOW).alias("maximum"),
        c.rolling_min(WINDOW).alias("minimum"),
        _divide(a.rolling_sum(WINDOW), v.rolling_sum(WINDOW)).alias("rolling_vwap"),
        _divide(v, v.rolling_mean(WINDOW)).alias("volume_ratio"),
        (count / (interval_min * 60)).alias("intensity"),
        _divide(buy, v).alias("buy_ratio"),
        _divide(buy - sell, v).alias("imbalance"),
        _divide(v, count).alias("avg_size"),
    )
    return bars.with_columns(*_statistics(bars)).with_columns(
        (_divide(c, pl.col("sma")) - 1).alias("deviation"),
        pl.col("log_ret").pow(2).rolling_sum(WINDOW).sqrt().alias("rv"),
        _divide(c - pl.col("sma"), pl.col("std")).alias("zscore"),
        (_divide(c, pl.col("rolling_vwap")) - 1).alias("vwap_deviation"),
        _divide(pl.col("ret").abs(), a).rolling_mean(WINDOW).alias("amihud"),
    )


def compare(expected: pl.DataFrame, actual: pl.DataFrame) -> dict:
    """Check key uniqueness, full coverage, null masks, fixed precision and floating errors."""
    report = {"passed": False, "expected": expected.height, "actual": actual.height,
              "missing_columns": sorted(set(expected.columns) - set(actual.columns)), "columns": {}}
    if report["missing_columns"] or not expected.height:
        return report
    left, right = expected.sort(KEY), actual.sort(KEY)
    left_keys, right_keys = left.select(KEY).rows(), right.select(KEY).rows()
    a, b = set(left_keys), set(right_keys)
    report.update(missing_keys=len(a-b), extra_keys=len(b-a),
                  duplicates=len(right_keys)-len(b), reference_duplicates=len(left_keys)-len(a))
    if a != b or len(a) != left.height or len(b) != right.height:
        return report
    report["passed"] = True
    for name in expected.columns:
        if name in KEY:
            continue
        stats = {"mismatches": 0, "null_mismatches": 0, "max_abs": 0.0, "max_rel": 0.0,
                 "valid": 0, "first": None}
        for i, (x, y) in enumerate(zip(left[name].to_list(), right[name].to_list(), strict=True)):
            if x is None or y is None:
                if x is y:
                    continue
                stats["null_mismatches"] += 1
            elif isfinite(x) and isfinite(y):
                stats["valid"] += 1
                error = abs(x-y)
                stats["max_abs"] = max(stats["max_abs"], error)
                if x:
                    stats["max_rel"] = max(stats["max_rel"], error / abs(x))
                if name in SCALES:
                    if error == 0 or (name != 'event_count' and error * SCALES[name] < 1e-4):
                        continue
                elif error <= 1e-9 + 1e-7 * abs(x):
                    continue
            stats["mismatches"] += 1
            report["passed"] = False
            if stats["first"] is None:
                stats["first"] = {"key": left_keys[i], "expected": str(x), "actual": str(y)}
        report["columns"][name] = stats
    return report
