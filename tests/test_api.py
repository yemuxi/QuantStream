import asyncio

import httpx
import polars as pl
import pytest

from quantstream import api
from quantstream.sdk import QuantClient


async def dispatch(request):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app)) as client:
        result = await client.send(request)
        return httpx.Response(result.status_code, content=result.content, headers=result.headers)


@pytest.fixture
def sdk():
    transport = httpx.MockTransport(lambda request: asyncio.run(dispatch(request)))
    with QuantClient(transport=transport) as client:
        yield client


@pytest.fixture
def verified():
    if not api.DATA.exists() or not api.REPORT.exists():
        pytest.skip("requires python -m quantstream.verify")
    return pl.read_parquet(api.DATA)


def test_series(sdk, verified):
    start = verified["ts_ms"].min()
    page = sdk.bars(start_ms=start, end_ms=start + 120000, offset=1)
    assert page["ts_ms"].to_list() == [start + 60000]
    assert "ret" not in page.columns
    assert sdk.bars(end_ms=start).schema == page.schema
    assert sdk.factors(limit=1)["ret"][0] is None
    assert "close" not in sdk.factors(limit=1).columns
    for period in (1, 5):
        last = verified.filter(pl.col("interval_min") == period)["ts_ms"].max()
        assert sdk.latest_bar(interval_min=period)["ts_ms"].to_list() == [last]
        assert sdk.latest_factors(interval_min=period)["ts_ms"].to_list() == [last]


def test_info(sdk, verified):
    assert sdk.symbols()["interval_min"].to_list() == [1, 5]
    assert set(sdk.factor_metadata()["name"]) == set(api.FACTOR_NAMES)
    assert sdk.quality()["passed"][0]
    response = sdk.http.get("/metrics")
    assert response.status_code == 200
    assert "qs_recovered_total" not in response.text
    assert 'qs_price{interval_min="5",source="verify_7d",symbol="BTCUSDT"} ' + str(
        verified.filter(pl.col("interval_min") == 5)["close"][-1]) in response.text
    assert "qs_factor_diff{" in response.text


def test_trades(sdk, tmp_path, monkeypatch):
    path = tmp_path / "day.parquet"
    pl.DataFrame(dict(ts_ms=[1, 2, 2, 3], price=[2.1] * 4, qty=[0.012] * 4,
                      is_buyer_maker=[False] * 4)).write_parquet(path)
    monkeypatch.setattr(api.replay, "files", lambda days=7: [path])
    page = sdk.trades(start_ms=2, end_ms=3, offset=1)
    assert page.rows() == [("BTCUSDT", 2, 2, 2.1, 0.012, False)]
    assert sdk.trades(offset=4).schema == page.schema


@pytest.mark.parametrize("params", [{"symbol": "ETHUSDT"}, {"interval_min": 2},
                                    {"limit": 0}, {"offset": -1}, {"start_ms": 2, "end_ms": 2},
                                    {"format": "unknown"}, {"start": 1}])
def test_invalid(sdk, params):
    assert sdk.http.get("/api/v1/bars", params=params).status_code == 422


def test_missing_data(sdk, tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DATA", tmp_path / "missing")
    with pytest.raises(httpx.HTTPStatusError) as err:
        sdk.bars()
    assert err.value.response.status_code == 503



@pytest.mark.parametrize("bad", [{}, [], None, {"passed":"false"}, {"passed":1}])
def test_invalid_report(sdk, monkeypatch, tmp_path, bad):
    monkeypatch.setattr(api, "DATA", tmp_path/"exists")
    api.DATA.touch()
    monkeypatch.setattr(api, "_report", lambda: bad)
    with pytest.raises(httpx.HTTPStatusError) as exc:
        sdk.bars()
    assert exc.value.response.status_code == 503
