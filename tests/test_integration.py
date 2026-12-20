import json
from pathlib import Path
import sys
"""Offline checks for the recovery drill. No broker, database or Redis required."""
from types import SimpleNamespace

import pytest
import requests

from quantstream import integration as job
from quantstream.pipeline import Stream


class Cache(dict):
    def mset(self, mapping):
        self.update(mapping)

    def mget(self, keys):
        return [self.get(k) for k in keys]

    def delete(self, *keys):
        for key in keys:
            del self[key]
        return len(keys)


class Store:
    dataset = "training"
    revision = 2
    injected_failures = 0
    outage = False
    outage_failures = 0

    def __init__(self):
        self.rows = []
        self.trades = []

    def insert(self, trades, rows, inject=False):
        self.trades.extend(trades)
        self.rows.extend(rows)
        self.injected_failures += int(inject)

    def bars(self):
        return list({(r["interval_min"], r["ts_ms"]): r for r in self.rows}.values())


def offline_child(topic, count, dataset, revision, path, phase):
    # Write every fake external effect before os._exit so the parent can audit it.
    def log(kind, data):
        with Path(path + ".log").open("a", encoding="utf8") as out:
            print(job.encode([kind, data]), file=out)

    class Writer(Store):
        retries = 0

        def insert(self, trades, rows, inject=False):
            log("insert", [len(trades), rows])
            self.injected_failures += int(inject)

    class Reader:
        def __init__(self, config):
            assert not config["enable.auto.commit"]
            assert config["broker.address.family"] == "v4"

        def assign(self, offsets):
            log("assign", offsets[0].offset)

        def commit(self, offsets, asynchronous):
            assert not asynchronous
            log("commit", offsets[0].offset)
            self.last = offsets
            return offsets

        def committed(self, offsets, timeout):
            return self.last

        def close(self):
            log("close", phase)

    events = fake_events()
    job.Consumer = Reader
    job.BATCH = 25
    job.fetch = lambda reader, pos, size: events[pos:pos+size]
    cache = Cache()
    job.consume_phase(topic, int(count), Writer(), cache, Path(path), phase)
    log("cache", cache)


def fake_events():
    return [(i * 60000, i, i + 100, 1000, False) for i in range(87)]


def test_restart_and_cache(monkeypatch, tmp_path):
    launch = job.subprocess.run

    def offline(cmd, **kwargs):
        source = "import runpy,sys;runpy.run_path(sys.argv[1])['offline_child'](*sys.argv[2:])"
        return launch([sys.executable, "-c", source, __file__, *cmd[4:]], **kwargs)

    monkeypatch.setattr(job.subprocess, "run", offline)
    path = tmp_path / "checkpoint.db"
    store = Store()
    store.retries = 0
    events = fake_events()
    faults = job.consume("trial", len(events), store, path)
    records = [json.loads(line) for line in Path(str(path)+".log").read_text().splitlines()]
    assert [v for k,v in records if k == "assign"] == [0, 25, 50]
    assert [v for k,v in records if k == "commit"] == [25, 50, 75, 87]
    assert [v for k,v in records if k == "close"] == ["finish"]
    assert [r["exit_code"] for r in faults.values()] == [81, 82, 0]
    assert faults["after_write_before_ack"]["trades"] == 25
    assert sum(v[0] for k,v in records if k == "insert") == len(events) + 25
    store.rows = [r for k,v in records if k == "insert" for r in v[1]]
    assert len(store.rows) > len(store.bars())
    oracle = Stream(revision=2)
    rows = [row for event in events for row in oracle.push(event)] + oracle.finish()
    assert store.bars() == rows
    offset, restored = job.restore(path, "trial")
    assert restored.snapshot() == oracle.snapshot() and offset == 87
    cache = Cache(records[-1][1])
    assert job.rebuild(store, cache) == 2
    assert cache == job.latest(store.dataset, rows)


def test_unexpected_exit(monkeypatch, tmp_path):
    monkeypatch.setattr(job.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=1))
    with pytest.raises(RuntimeError, match="expected 81"):
        job.consume("trial", 100, Store(), tmp_path / "state.db")


def test_mismatched_checkpoint(tmp_path):
    path = tmp_path / "checkpoint.db"
    job.checkpoint(path, "topic", Stream(), 5)
    with pytest.raises(ValueError, match="offset"):
        job.restore(path, "topic")


def test_kafka_gap():
    msg = SimpleNamespace(offset=lambda: 5, error=lambda: None,
                          value=lambda: job.TRADE.pack(0, 4, 5, 6, True))
    client = SimpleNamespace(consume=lambda *args, **kwargs: [msg])
    with pytest.raises(ValueError, match="offset"):
        job.fetch(client, 4, 1)


def test_retry_preserves_body(monkeypatch):
    store = job.Warehouse("dataset", 3)
    calls = []

    def post(url, data, **kwargs):
        calls.append((url, data))
        if len(calls) == 1:
            raise requests.ConnectionError()
        response = requests.Response()
        response.status_code = 200
        response._content = b""
        return response

    monkeypatch.setattr(store.session, "post", post)
    monkeypatch.setattr(job.time, "sleep", lambda delay: None)
    store.insert([(1, 0, 2, 3, True)], [], inject=True)
    assert store.injected_failures == store.retries == 1
    assert calls[0][0] != calls[1][0] == job.HTTP
    assert calls[0][1] == calls[1][1] == b"dataset\tBTCUSDT\t0\t1\t2\t3\t1\t3\n"


def test_opt_in_outage_restarts_before_retry(monkeypatch):
    commands = []
    store = job.Warehouse("dataset", 3)
    store.outage = True

    def run(cmd, **kwargs):
        assert cmd[:2] == ["docker", "compose"]
        commands.append(cmd[4])
        return SimpleNamespace(stdout="127.0.0.1:18123")

    def post(url, **kwargs):
        commands.append("post")
        if commands.count("post") < 3:
            raise requests.ConnectionError()
        return SimpleNamespace(status_code=200, text="", raise_for_status=lambda: None)

    monkeypatch.setattr(job.subprocess, "run", run)
    monkeypatch.setattr(store.session, "post", post)
    monkeypatch.setattr(job.time, "sleep", lambda delay: None)
    store.insert([(1, 0, 2, 3, True)], [], inject=True)
    assert commands == ["post", "port", "stop", "post", "start", "post"]
    assert store.outage_failures == store.injected_failures == 1
    assert store.retries == 2


def test_refuse_wrong_service(monkeypatch):
    commands = []

    def run(cmd, **kwargs):
        commands.append(cmd[4])
        return SimpleNamespace(stdout="127.0.0.1:28123")

    monkeypatch.setattr(job.subprocess, "run", run)
    with pytest.raises(RuntimeError, match="binding"), job.clickhouse_outage():
        pytest.fail("unexpected stop")
    assert commands == ["port"]
