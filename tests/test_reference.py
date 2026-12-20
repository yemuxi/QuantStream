import math

import polars as pl
import pytest

from quantstream.reference import compare, reference


def test_ties_at_window_edge_and_partial_file(tmp_path):
    paths = [tmp_path / "a.parquet", tmp_path / "b.parquet"]
    for path, times, prices in zip(paths, [[1, 1], [59999, 60000]], [[3., 2.], [4., 7.]], strict=True):
        pl.DataFrame({
            "ts_ms": times, "price": prices, "qty": [1.0, 2.0], "is_buyer_maker": [True, False],
        }).write_parquet(path)
    bars = reference(paths, 1)
    assert bars["ts_ms"].to_list() == [0, 60000]
    row = bars.row(0, named=True)
    assert [row[x] for x in ("open", "high", "low", "close")] == [3, 4, 2, 4]
    assert row["event_count"] == 3
    assert row["vwap"] == 11 / 4
    assert row["buy_ratio"] == 0.5
    assert row["intensity"] == pytest.approx(3 / 60)
    assert reference(paths, 5)["volume"].item() == 6


def test_window_warmup_and_constant_values(tmp_path):
    path = tmp_path / "flat.parquet"
    pl.DataFrame({
        "ts_ms": [i*60000 for i in range(21)], "price": [10.] * 21,
        "qty": [1.] * 21, "is_buyer_maker": [False] * 21,
    }).write_parquet(path)
    bars = reference([path], 1)
    assert bars.width == 33
    for name in ("ema", "sma", "rolling_vwap"):
        assert bars[name].null_count() == 19
        assert bars[name][-1] == 10
    for name in ("rv", "amihud", "momentum"):
        assert bars[name].null_count() == 20
        assert bars[name][-1] == 0
    assert bars["zscore"].null_count() == bars["correlation"].null_count() == 21
    assert compare(bars, bars.reverse())["passed"]
    for broken in (
        bars.slice(1), bars.drop("ret"), pl.concat([bars, bars.head(1)]),
        bars.with_columns(pl.lit(0.).alias("zscore")),
        bars.with_columns(pl.lit(math.nan).alias("correlation")),
        bars.with_columns((pl.col("volume")+0.001).alias("volume")),
        bars.with_columns((pl.col("event_count")+0.1).alias("event_count")),
    ):
        assert not compare(bars, broken)["passed"]
