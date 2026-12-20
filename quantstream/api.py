"""Read-only API for the verified seven-day replay. All ranges are UTC [start_ms,end_ms)."""
import json
from io import BytesIO
from pathlib import Path
from typing import Annotated, Literal

import polars as pl
from fastapi import APIRouter, FastAPI, HTTPException, Query, Response
from prometheus_client import CollectorRegistry, Counter, Gauge, generate_latest, CONTENT_TYPE_LATEST
from pydantic import BaseModel, ConfigDict, Field, model_validator

from . import replay
from .factors import FACTOR_NAMES, _PLAN, FactorEngine

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / ".runtime/verify_7d.parquet"
REPORT = ROOT / "reports/verify_7d.json"
KEYS = ["symbol", "ts_ms", "interval_min", "revision", "available_ms"]
TRADES = dict(symbol=pl.String, ts_ms=pl.Int64, seq=pl.Int64, price=pl.Float64,
              qty=pl.Float64, is_buyer_maker=pl.Boolean)
app = FastAPI(title="QuantStream", description=__doc__)
router = APIRouter(prefix="/api/v1")
MAX = 2**63 - 1


class Page(BaseModel):
    model_config = ConfigDict(extra="forbid")
    symbol: Literal["BTCUSDT"] = "BTCUSDT"
    start_ms: int = Field(0, ge=0, le=MAX)
    end_ms: int = Field(MAX, ge=1, le=MAX)
    offset: int = Field(0, ge=0, le=2**31 - 1)
    limit: int = Field(1000, ge=1, le=50000)
    format: Literal["json", "parquet"] = "json"

    @model_validator(mode="after")
    def ordered(self):
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms must exceed start_ms")
        return self


class Series(Page):
    interval_min: int = 1

    @model_validator(mode="after")
    def interval(self):
        if self.interval_min not in (1, 5):
            raise ValueError("interval_min must be 1 or 5")
        return self


def _report():
    try:
        return json.loads(REPORT.read_text(encoding="utf8"))
    except (OSError, ValueError):
        raise HTTPException(503, "Replay report unavailable") from None


def _data():
    report = _report()
    if not DATA.is_file() or not isinstance(report, dict) or report.get("passed") is not True:
        raise HTTPException(503, "Run python -m quantstream.verify first")
    return pl.scan_parquet(DATA)


def _render(frame, query, name):
    if query.format == "json":
        return frame.to_dicts()
    buffer = BytesIO()
    frame.write_parquet(buffer)
    return Response(buffer.getvalue(), media_type="application/vnd.apache.parquet",
                    headers={"Content-Disposition": f'attachment; filename="{name}.parquet"'})


def _series(q, name, latest=False):
    rows = _data().filter(
        pl.col("symbol") == q.symbol, pl.col("interval_min") == q.interval_min,
        pl.col("ts_ms").is_between(q.start_ms, q.end_ms, closed="left"),
    ).sort("ts_ms", descending=latest)
    rows = rows.select(KEYS + list(FACTOR_NAMES)) if name == "factors" else rows.drop(FACTOR_NAMES)
    return _render(rows.slice(q.offset, 1 if latest else q.limit).collect(), q, name)


@router.get("/bars")
def bars(q: Annotated[Series, Query()]):
    return _series(q, "bars")


@router.get("/bars/latest")
def latest_bar(q: Annotated[Series, Query()]):
    return _series(q, "bars", True)


@router.get("/factors")
def factors(q: Annotated[Series, Query()]):
    return _series(q, "factors")


@router.get("/factors/latest")
def latest_factors(q: Annotated[Series, Query()]):
    return _series(q, "factors", True)


@router.get("/trades")
def trades(q: Annotated[Page, Query()]):
    paths = replay.files(7)
    if not all(path.is_file() for path in paths):
        raise HTTPException(503, "Training files unavailable")
    # Timestamp order matches physical sequence. Count only the timestamp
    # column to seek directly even for late ranges and duplicate timestamps.
    first = (pl.scan_parquet(paths).filter(pl.col("ts_ms") < q.start_ms)
             .select(pl.len()).collect().item()) if q.start_ms else 0
    rows = []
    for ts, seq, ticks, units, maker in replay.events(paths, start=first + q.offset):
        if ts >= q.end_ms:
            break
        rows.append((q.symbol, ts, seq, ticks / 10, units / 1000, maker))
        if len(rows) == q.limit:
            break
    return _render(pl.DataFrame(rows, schema=TRADES, orient="row"), q, "trades")


@router.get("/quality")
def quality():
    return _report()


@router.get("/symbols")
def symbols():
    return (_data().select("symbol", "interval_min").unique()
            .sort("symbol", "interval_min").collect().to_dicts())


@router.get("/factors/metadata")
def metadata():
    window = FactorEngine().window
    return [{"name": name, "inputs": inputs, "engine_window": window}
            for name, inputs, _ in _PLAN]


app.include_router(router)


@app.get("/metrics")
def metrics():
    """Historical snapshot. Recovery counts are unavailable in verify reports."""
    data = _data().collect()
    report = _report()
    registry = CollectorRegistry()
    for metric, count in [("events", report["events"]),
                          ("quality_errors", report["invalid"] + report["duplicates"])]:
        counter = Counter("qs_" + metric, "Verified replay " + metric,
                          ["source"], registry=registry)
        counter.labels("verify_7d").inc(count)

    def gauge(name, help_text, *labels):
        return Gauge("qs_" + name, help_text, ["source", "symbol", "interval_min", *labels],
                     registry=registry)

    price = gauge("price", "Final candle close")
    volume = gauge("volume", "Final candle base quantity")
    latency = gauge("latency_ms", "Mean event time from candle close to availability in ms")
    lag = gauge("lag", "Replay events minus events represented by candles")
    value = gauge("factor_value", "Final candle factor", "factor")
    diff = gauge("factor_diff", "Maximum absolute replay vs reference error", "factor")
    for period, checks in report["windows"].items():
        rows = data.filter(pl.col("interval_min") == int(period)).sort("ts_ms")
        last = rows.row(-1, named=True)
        labels = ("verify_7d", last["symbol"], period)
        price.labels(*labels).set(last["close"])
        volume.labels(*labels).set(last["volume"])
        latency.labels(*labels).set((rows["available_ms"] - rows["ts_ms"]).mean()
                                    - int(period) * 60000)
        lag.labels(*labels).set(report["events"] - rows["event_count"].sum())
        for name in FACTOR_NAMES:
            if last[name] is not None:
                value.labels(*labels, name).set(last[name])
            error = checks["columns"][name]["max_abs"]
            if error is not None:
                diff.labels(*labels, name).set(error)
    return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)
