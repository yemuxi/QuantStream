"""BTCUSDT public aggregate trades. Run with python -m quantstream.live --duration 1800."""
import argparse
import asyncio
import json
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import websockets
from websockets.exceptions import WebSocketException

SYMBOL = "BTCUSDT"
WS = "wss://fstream.binance.com/market/ws/btcusdt@aggTrade"
REST = "https://fapi.binance.com/fapi/v1/aggTrades"
STOP = Path(".runtime/STOP")


def fetch_page(start, count, proxy):
    proxies = {"https": proxy} if proxy else None
    response = requests.get(
        REST, params={"symbol": SYMBOL, "fromId": start, "limit": count},
        proxies=proxies, timeout=(4, 8),
    )
    response.raise_for_status()
    return response.json()


def normalize(data, received):
    if (data.get("s", SYMBOL) != SYMBOL or data.get("e", "aggTrade") != "aggTrade"
            or type(data["m"]) is not bool or type(data["a"]) is not int
            or data["a"] < 0 or type(data["T"]) is not int or data["T"] <= 0):
        raise ValueError("Invalid aggregate trade identity")
    price, qty = float(data["p"]), float(data["q"])
    if not all(math.isfinite(x) and x > 0 for x in (price, qty)):
        raise ValueError("Invalid trade price or quantity")
    return dict(ts_ms=data["T"], price=price, qty=qty, is_buyer_maker=data["m"],
                source_sequence=data["a"], symbol=SYMBOL, receive_time_ns=received)


class Sequence:
    """One ordered writer. Limit pending WebSocket frames via max_queue during REST repair."""

    def __init__(self, output, on_trade, proxy):
        self.output, self.on_trade, self.proxy = output, on_trade, proxy
        self.last = None
        self.stats = dict(first_id=None, last_id=None, events=0, duplicates=0,
                          gaps=[], rest_events=0, websocket_events=0)

    def emit(self, raw, trade, source):
        ident = trade["source_sequence"]
        if self.last is not None and ident != self.last + 1:
            raise ValueError(f"Expected aggregate ID {self.last + 1}, got {ident}")
        self.output.write(json.dumps(dict(source=source, data=raw,
                                         receive_time_ns=trade["receive_time_ns"])) + "\n")
        if self.on_trade:
            self.on_trade(trade)
        if self.last is None:
            self.stats["first_id"] = ident
        self.last = self.stats["last_id"] = ident
        self.stats["events"] += 1
        self.stats[source + "_events"] += 1

    async def accept(self, raw):
        current = normalize(raw, time.time_ns())
        ident = current["source_sequence"]
        if self.last is not None and ident <= self.last:
            self.stats["duplicates"] += 1
            return
        if self.last is not None and ident > self.last + 1:
            started = time.monotonic()
            gap = dict(first=self.last + 1, last=ident - 1, received=0, repaired=False)
            self.stats["gaps"].append(gap)
            try:
                while self.last + 1 < ident:
                    if STOP.exists():
                        raise InterruptedError("Quota stop")
                    count = min(1000, ident - self.last - 1)
                    page = await asyncio.to_thread(fetch_page, self.last + 1, count, self.proxy)
                    if not isinstance(page, list) or not 0 < len(page) <= count:
                        raise ValueError("Missing or oversized REST page")
                    received = time.time_ns()
                    for item in page:
                        self.emit(item, normalize(item, received), "rest")
                        gap["received"] += 1
                gap["repaired"] = True
            finally:
                gap["seconds"] = time.monotonic() - started
        self.emit(raw, current, "websocket")


def save(report, stats):
    tmp = report.with_suffix(".tmp")
    tmp.write_text(json.dumps(stats, indent=2), encoding="utf-8")
    os.replace(tmp, report)


async def run_live(duration=1800, proxy=None, on_trade=None, output=Path(".runtime/live"),
                   report=Path("reports/live_feed_report.json"), disconnect_after=30):
    """Call synchronous on_trade(dict) for each ordered, unique trade, including REST repairs."""
    if not 0 < disconnect_after < duration or not math.isfinite(duration):
        raise ValueError("Require 0 < disconnect_after < duration")
    output, report = Path(output), Path(report)
    output.mkdir(parents=True, exist_ok=True)
    report.parent.mkdir(parents=True, exist_ok=True)
    archive = output / f"{SYMBOL}-{time.time_ns()}.jsonl"
    with archive.open("x", encoding="utf-8") as handle:
        stream = Sequence(handle, on_trade, proxy)
        stats = stream.stats
        stats.update(started=datetime.now(timezone.utc).isoformat(), archive=str(archive),
                     duration_requested=duration, symbol=SYMBOL, passed=False, disconnect=None,
                     connections=0, transient_errors=[], status="running")
        start = last_save = time.monotonic()
        end = start + duration
        last_tick = None
        backoff = 1
        save(report, stats)
        try:
            while time.monotonic() < end and not STOP.exists():
                try:
                    async with websockets.connect(
                        WS, proxy=proxy or True, open_timeout=10, close_timeout=2,
                        ping_interval=20, ping_timeout=15, max_queue=4096,
                    ) as ws:
                        stats["connections"] += 1
                        last_frame = time.monotonic()
                        while not STOP.exists():
                            now = time.monotonic()
                            if now >= end:
                                break
                            if stream.last is not None and stats["disconnect"] is None and now - start >= disconnect_after:
                                stats["disconnect"] = dict(before=stream.last, at_seconds=now-start)
                                break
                            try:
                                raw = await asyncio.wait_for(ws.recv(), min(1.0, end-now))
                            except TimeoutError:
                                if time.monotonic() - last_frame >= 15:
                                    raise TimeoutError("No frames for 15s")
                                continue
                            last_frame = time.monotonic()
                            payload = json.loads(raw)
                            try:
                                previous = stream.last
                                await stream.accept(payload)
                            except OSError as error:
                                raise RuntimeError(f"Processing failure: {type(error).__name__}") from error
                            if stream.last == previous:
                                continue
                            last_tick = time.monotonic()
                            marker = stats["disconnect"]
                            if marker and "after" not in marker and payload["a"] > marker["before"]:
                                marker["after"] = payload["a"]
                                marker["recovered_seconds"] = last_tick - start - marker["at_seconds"]
                                marker["missing"] = payload["a"] - marker["before"] - 1
                            backoff = 1
                            if last_tick - last_save >= 10:
                                handle.flush()
                                stats["elapsed_seconds"] = last_tick - start
                                save(report, stats)
                                last_save = last_tick
                except (WebSocketException, OSError) as error:
                    stats["transient_errors"].append(dict(at=time.monotonic()-start, error=type(error).__name__))
                    await asyncio.sleep(max(0, min(backoff, end-time.monotonic())))
                    backoff = min(30, backoff * 2)
                    continue
                if stats["disconnect"] and "after" not in stats["disconnect"]:
                    await asyncio.sleep(2)
            marker = stats["disconnect"]
            stats["passed"] = bool(duration >= 1800 and not STOP.exists() and marker
                and marker.get("missing", 0) > 0 and last_tick and last_tick >= end - 15
                and stats["last_id"] - stats["first_id"] + 1 == stats["events"]
                and all(g["repaired"] for g in stats["gaps"]))
            stats["status"] = "stopped" if STOP.exists() else "finished"
        except BaseException as error:
            stats.update(status="failed", error=type(error).__name__)
            raise
        finally:
            handle.flush()
            stats["elapsed_seconds"] = time.monotonic() - start
            save(report, stats)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=1800)
    parser.add_argument("--disconnect-after", type=float, default=30)
    parser.add_argument("--proxy")
    parser.add_argument("--output", type=Path, default=Path(".runtime/live"))
    parser.add_argument("--report", type=Path, default=Path("reports/live_feed_report.json"))
    args = parser.parse_args()
    stats = asyncio.run(run_live(**vars(args)))
    print(json.dumps(stats, indent=2))
    return 0 if stats["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

