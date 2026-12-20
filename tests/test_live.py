"""Offline fail-closed tests for the public aggregate trade stream."""
import asyncio
import io
import json

import pytest

from quantstream import live


def trade(i):
    return dict(a=i, p="42.1", q="0.123", T=1_735_001_000_000, m=False)


def test_paginate_then_resume_buffered_websocket(monkeypatch, tmp_path):
    monkeypatch.setattr(live, "STOP", tmp_path / "STOP")
    requests = []

    def page(start, size, proxy):
        requests.append((start, size, proxy))
        return [trade(i) for i in range(start, start + size)]

    monkeypatch.setattr(live, "fetch_page", page)
    out = io.StringIO()
    received = []
    stream = live.Sequence(out, received.append, "http://localhost:7897")
    for i in (100, 100, 1102, 1103, 1090):
        asyncio.run(stream.accept(trade(i)))
    assert requests == [(101, 1000, "http://localhost:7897"), (1101, 1, "http://localhost:7897")]
    assert [r["source_sequence"] for r in received] == list(range(100, 1104))
    assert stream.stats["duplicates"] == 2
    assert stream.stats["gaps"][0]["repaired"]
    assert stream.stats["rest_events"] == 1001
    assert [json.loads(line)["data"]["a"] for line in out.getvalue().splitlines()] == list(range(100, 1104))


@pytest.mark.parametrize("page", [[], [trade(3)], [trade(1)], [trade(2), trade(3), trade(4)]])
def test_missing_ids_never_skipped(monkeypatch, tmp_path, page):
    monkeypatch.setattr(live, "STOP", tmp_path / "STOP")
    monkeypatch.setattr(live, "fetch_page", lambda *_: page)
    stream = live.Sequence(io.StringIO(), None, None)
    asyncio.run(stream.accept(trade(1)))
    with pytest.raises(ValueError):
        asyncio.run(stream.accept(trade(4)))
    assert stream.last == 1
    assert not stream.stats["gaps"][0]["repaired"]


@pytest.mark.parametrize("override", [dict(s="ETHUSDT"), dict(q="0"), dict(p="nan"), dict(m=1)])
def test_invalid_event(override):
    with pytest.raises(ValueError):
        live.normalize(trade(1) | override, 1)


@pytest.mark.parametrize('duration', [6, 1800])
def test_controlled_reconnect(monkeypatch, tmp_path, duration):
    clock = [0.0]
    identifiers = iter([1, 2, 5, 6])

    class MockSocket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        async def recv(self):
            clock[0] += 1
            return json.dumps(trade(next(identifiers, 6)))

    async def delay(seconds):
        clock[0] += seconds

    from types import SimpleNamespace
    import time
    monkeypatch.setattr(live, "time", SimpleNamespace(monotonic=lambda: clock[0], time_ns=time.time_ns))
    monkeypatch.setattr(live, "STOP", tmp_path / "STOP")
    monkeypatch.setattr(live.websockets, "connect", lambda *a, **kw: MockSocket())
    monkeypatch.setattr(live.asyncio, "sleep", delay)
    monkeypatch.setattr(live, "fetch_page", lambda *_: [trade(3), trade(4)])
    path = tmp_path / "report.json"
    report = asyncio.run(live.run_live(duration, output=tmp_path, report=path, disconnect_after=2))
    assert json.loads(path.read_text()) == report
    assert report["connections"] == 2
    assert report["disconnect"]["missing"] == 2
    assert report["events"] == 6
    assert not report["passed"]  # short runs and stale duplicate-only tails must both fail

