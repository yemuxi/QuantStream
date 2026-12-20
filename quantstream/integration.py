"""One-day integration and recovery drill. Run from the project root."""
import argparse
from contextlib import closing, contextmanager, nullcontext
import json
import os
from pathlib import Path
import socket
import sqlite3
import struct
import subprocess
import sys
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
import polars as pl
import redis
import requests

from .pipeline import Stream
from .reference import compare, reference
from .replay import dataset_version, events, files

ROOT = Path(__file__).resolve().parents[1] / ".runtime"
BROKER = {"bootstrap.servers": "127.0.0.1:19092", "broker.address.family": "v4"}
TRADE = struct.Struct(">QQQQ?")
HTTP = "http://127.0.0.1:18123/"
BATCH = 25000


def check_stop():
    if (ROOT / "STOP").exists():
        raise SystemExit("Stopped by quota monitor")


def encode(row):
    return json.dumps(row, separators=(",", ":"), allow_nan=False, sort_keys=True)


def publish(topic, paths):
    admin = AdminClient(BROKER)
    admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=30)[topic].result()
    producer = Producer({**BROKER, "enable.idempotence": True, "compression.type": "lz4",
                         "linger.ms": 10, "message.timeout.ms": 30000})
    errors = []

    def delivered(error, msg):
        if error and not errors:
            errors.append(str(error))

    count = 0
    for count, event in enumerate(events(paths), 1):
        if count % 10000 == 0:
            check_stop()
            producer.poll(0)
        while not errors:
            try:
                producer.produce(topic, TRADE.pack(*event), partition=0, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(.2)
                check_stop()
        if errors:
            raise RuntimeError(errors)
    if producer.flush(40) or errors or not count:
        raise RuntimeError(f"Incomplete delivery: {errors}")
    return count


@contextmanager
def clickhouse_outage():
    """Opt-in drill only. Refuse to touch a service with a different host binding."""
    project = ROOT.parent
    compose = ["docker", "compose", "-f", str(project / "docker-compose.yml")]

    def run(*args):
        return subprocess.run([*compose, *args], cwd=project, check=True,
                              stdout=subprocess.PIPE, timeout=90, text=True).stdout.strip()

    if run("port", "clickhouse", "8123") != "127.0.0.1:18123":
        raise RuntimeError("Unexpected ClickHouse binding")
    check_stop()
    try:
        run("stop", "--timeout", "20", "clickhouse")
        yield
    finally:
        # Even a quota stop during the drill must leave the service started.
        run("start", "clickhouse")


class Warehouse:
    def __init__(self, dataset, revision):
        self.dataset = dataset
        self.revision = revision
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.auth = ("quantstream", os.getenv("QS_CH_PASSWORD") or "local_demo")
        self.retries = 0
        self.injected_failures = 0
        self.outage = False
        self.outage_failures = 0

    def query(self, sql, body=b"", inject=False):
        limit = 12 if inject and self.outage else 4
        for attempt in range(limit):
            stopped = inject and self.outage and attempt == 1
            check_stop()
            try:
                url = HTTP
                drill = clickhouse_outage() if stopped else nullcontext()
                with drill, socket.socket() as reserved:
                    if inject and attempt == 0:
                        # Real connection refusal on a bound, non-listening local port.
                        reserved.bind(("127.0.0.1", 0))
                        url = f"http://127.0.0.1:{reserved.getsockname()[1]}/"
                    response = self.session.post(url, data=body, timeout=(3, 30),
                        params=dict(database="quantstream", query=sql, wait_end_of_query=1,
                                    param_dataset=self.dataset))
                if stopped and response.ok:
                    raise RuntimeError("ClickHouse accepted write despite outage")
                if response.status_code < 500:
                    response.raise_for_status()
                    return response.text
                if attempt == limit - 1:
                    response.raise_for_status()
            except (requests.ConnectionError, requests.Timeout):
                if attempt == limit - 1:
                    raise
                if url != HTTP:
                    self.injected_failures += 1
            if stopped:
                self.outage_failures += 1
            self.retries += 1
            time.sleep(min(3, .25 * 2**attempt))

    def setup(self):
        self.query("""CREATE TABLE IF NOT EXISTS trades (
            dataset String, symbol LowCardinality(String), seq UInt64, ts_ms UInt64,
            price_ticks UInt64, qty_units UInt64, maker UInt8, revision UInt64)
            ENGINE=MergeTree ORDER BY (dataset,symbol,seq)""")
        self.query("""CREATE TABLE IF NOT EXISTS bars (
            dataset String, symbol String, interval_min UInt8, ts_ms UInt64,
            revision UInt64, payload String)
            ENGINE=MergeTree ORDER BY (dataset,symbol,interval_min,ts_ms)""")

    def insert(self, trades, rows, inject=False):
        body = "".join(
            f"{self.dataset}\tBTCUSDT\t{seq}\t{ts}\t{price}\t{qty}\t{int(maker)}\t{self.revision}\n"
            for ts, seq, price, qty, maker in trades)
        self.query("INSERT INTO trades FORMAT TabSeparated", body.encode(), inject)
        if rows:
            body = "\n".join(encode(dict(dataset=self.dataset, symbol=r["symbol"],
                interval_min=r["interval_min"], ts_ms=r["ts_ms"], revision=self.revision,
                payload=encode(r))) for r in rows)
            self.query("INSERT INTO bars FORMAT JSONEachRow", body.encode())

    def bars(self):
        result = self.query("""SELECT argMax(payload, revision) AS data FROM bars
            WHERE dataset={dataset:String} GROUP BY symbol,interval_min,ts_ms
            ORDER BY interval_min,ts_ms FORMAT JSONEachRow""")
        return [json.loads(json.loads(line)["data"]) for line in result.splitlines()]


    def counts(self):
        result = {}
        for table, keys in [("trades", "symbol,seq"), ("bars", "symbol,interval_min,ts_ms")]:
            raw = self.query(f"""SELECT count(),sum(n),sum(current_rows),countIf(current_rows>0)
                FROM (SELECT count() AS n,countIf(revision={self.revision}) AS current_rows
                      FROM {table} WHERE dataset={{dataset:String}} GROUP BY {keys}
                      SETTINGS optimize_aggregation_in_order=1)""")
            result[table] = dict(zip(("logical", "physical", "run_physical", "run_logical"),
                                     map(int, raw.split()), strict=True))
        return result


def latest(dataset, rows):
    values = {}
    for row in rows:
        key = f"qs:{dataset}:{row['symbol']}:{row['interval_min']}"
        if key not in values or row["ts_ms"] > values[key]["ts_ms"]:
            values[key] = row
    return {k: encode(v) for k, v in values.items()}


def checkpoint(path, topic, stream, offset):
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS progress(topic TEXT PRIMARY KEY, pos INTEGER, state TEXT)")
        db.execute("INSERT OR REPLACE INTO progress VALUES (?,?,?)",
                   (topic, offset, encode(stream.snapshot())))


def restore(path, topic):
    with closing(sqlite3.connect(path)) as db:
        offset, state = db.execute("SELECT pos,state FROM progress WHERE topic=?", (topic,)).fetchone()
    stream = Stream.restore(json.loads(state))
    if stream.frontier + 1 != offset:
        raise ValueError("Snapshot and Kafka offset disagree")
    return offset, stream


def fetch(consumer, offset, size):
    trades = []
    deadline = time.monotonic() + 60
    while len(trades) < size:
        check_stop()
        if time.monotonic() > deadline:
            raise TimeoutError(f"Kafka stalled at {offset}")
        for message in consumer.consume(size - len(trades), timeout=.25):
            if message.error():
                raise RuntimeError(message.error())
            event = TRADE.unpack(message.value())
            if message.offset() != offset or event[1] != offset:
                raise ValueError(f"Unexpected Kafka offset or trade sequence at {offset}")
            trades.append(event)
            offset += 1
    return trades


EXIT = {"consumer_interruption": 81, "after_write_before_ack": 82, "finish": 0}


def consume_phase(topic, count, warehouse, cache, path, phase):
    offset, stream = restore(path, topic)
    start = offset
    if stream.revision != warehouse.revision:
        raise ValueError("Unexpected stream revision")

    def report(pos, **details):
        print(encode(dict(topic=topic, phase=phase, pid=os.getpid(), start=start,
                          restart_at=pos, retries=warehouse.retries,
                          refused=warehouse.injected_failures, outage_failures=warehouse.outage_failures,
                          **details)), flush=True)

    with closing(Consumer({**BROKER, "group.id": topic, "enable.auto.commit": False,
                           "enable.auto.offset.store": False, "auto.offset.reset": "error"})) as client:
        client.assign([TopicPartition(topic, 0, offset)])
        while offset < count:
            trades = fetch(client, offset, min(BATCH, count - offset))
            rows = []
            for event in trades:
                rows.extend(stream.push(event))
            end = offset + len(trades)
            if stream.invalid or stream.duplicates or stream.frontier != end - 1:
                raise ValueError("Unexpected rejected trades")
            if end == count:
                rows.extend(stream.finish())
            if offset >= BATCH and phase == "consumer_interruption":
                report(offset, discarded=len(trades))
                os._exit(EXIT[phase])
            warehouse.insert(trades, rows, inject=offset == 0)
            if rows and offset >= 2 * BATCH and phase == "after_write_before_ack":
                report(offset, trades=len(trades), bars=len(rows))
                os._exit(EXIT[phase])
            if rows:
                cache.mset(latest(warehouse.dataset, rows))
            checkpoint(path, topic, stream, end)
            offsets = client.commit(offsets=[TopicPartition(topic, 0, end)], asynchronous=False)
            if not offsets or offsets[0].error:
                raise RuntimeError(f"Kafka commit failed: {offsets}")
            offset = end
        else:
            committed, = client.committed([TopicPartition(topic, 0)], timeout=15)
            if committed.offset != count:
                raise RuntimeError("Unexpected final committed offset")
            report(offset)


def redis_client():
    return redis.Redis(host="127.0.0.1", port=16379, decode_responses=True,
                       socket_timeout=5, socket_connect_timeout=3)


def worker(topic, count, dataset, revision, path, phase, option=None):
    warehouse = Warehouse(dataset, int(revision))
    warehouse.outage = option == "--clickhouse-outage"
    with closing(warehouse.session), closing(redis_client()) as cache:
        consume_phase(topic, int(count), warehouse, cache, Path(path), phase)


def consume(topic, count, warehouse, path):
    # Only the supervisor initializes SQLite. Each fresh interpreter restores it.
    if path.exists():
        raise FileExistsError(path)
    checkpoint(path, topic, Stream(revision=warehouse.revision), 0)
    faults = {}
    previous = 0
    for phase, expected in EXIT.items():
        check_stop()
        cmd = [sys.executable, "-m", "quantstream.integration", "--worker", topic,
               str(count), warehouse.dataset, str(warehouse.revision), str(path), phase]
        if warehouse.outage and previous == 0:
            cmd.append("--clickhouse-outage")
        child = subprocess.run(cmd, stdout=subprocess.PIPE, timeout=900)
        if child.returncode != expected:
            raise RuntimeError(f"{phase} exited {child.returncode}, expected {expected}")
        report = json.loads(child.stdout)
        offset, stream = restore(path, topic)
        if (report["topic"] != topic or report["phase"] != phase
                or report["start"] != previous or report["restart_at"] != offset
                or stream.revision != warehouse.revision or not previous < offset <= count
                or (phase == "finish") != (offset == count)):
            raise RuntimeError(f"Invalid recovery report: {report}")
        warehouse.retries += report["retries"]
        warehouse.injected_failures += report["refused"]
        warehouse.outage_failures += report["outage_failures"]
        faults[phase] = dict(report, exit_code=child.returncode)
        previous = offset
    return faults


def rebuild(warehouse, cache):
    expected = latest(warehouse.dataset, warehouse.bars())
    if len(expected) != 2 or cache.mget(list(expected)) != list(expected.values()):
        raise RuntimeError("Redis inconsistent before deletion")
    deleted = cache.delete(*expected)
    if deleted != 2 or any(cache.mget(list(expected))):
        raise RuntimeError("Cache loss injection failed")
    cache.mset(latest(warehouse.dataset, warehouse.bars()))
    if cache.mget(list(expected)) != list(expected.values()):
        raise RuntimeError("Redis rebuild mismatch")
    return deleted


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clickhouse-outage", action="store_true",
                        help="Also stop and restart this project's ClickHouse during the first insert")
    args = parser.parse_args()
    check_stop()
    ROOT.mkdir(exist_ok=True)
    paths = files(1)
    dataset = dataset_version(paths)
    topic = "qs-" + uuid.uuid4().hex
    path = ROOT / f"{topic}.sqlite3"
    warehouse = Warehouse(dataset, time.time_ns() // 1000)
    warehouse.outage = args.clickhouse_outage
    cache = redis_client()
    start = time.monotonic()
    with closing(warehouse.session), closing(cache):
        warehouse.setup()
        cache.ping()
        count = publish(topic, paths)
        sent = time.monotonic()
        faults = consume(topic, count, warehouse, path)
        consumed = time.monotonic()
        offset, stream = restore(path, topic)
        rows = warehouse.bars()
        counts = warehouse.counts()
        faults["redis_rebuilt_keys"] = rebuild(warehouse, cache)
        faults["clickhouse_simulated_connection_refusals"] = warehouse.injected_failures
        faults["clickhouse_service_stop_failures_observed"] = warehouse.outage_failures
        checks = {}
        for interval in (1, 5):
            actual = pl.DataFrame([r for r in rows if r["interval_min"] == interval],
                                  infer_schema_length=None)
            checks[interval] = compare(reference(paths, interval), actual)
        replay = faults.get("after_write_before_ack", {})
        passed = (
            "consumer_interruption" in faults and warehouse.injected_failures == 1
            and warehouse.outage_failures == int(warehouse.outage)
            and count == offset and not stream.minutes and stream.five is None
            and all(r["revision"] == warehouse.revision for r in rows)
            and all(v["passed"] for v in checks.values())
            and len(rows) == sum(v["expected"] for v in checks.values())
            and all(counts[k]["logical"] == counts[k]["run_logical"] == n
                    and replay.get(k, 0) > 0 and counts[k]["run_physical"] >= n + replay[k]
                    for k, n in (("trades", count), ("bars", len(rows))))
        )
        print(encode(dict(passed=passed, topic=topic, dataset=dataset, revision=warehouse.revision,
                          published=count, committed=offset, counts=counts, faults=faults,
                          checkpoint=str(path), retries=warehouse.retries, checks=checks,
                          publish_seconds=sent-start, consume_seconds=consumed-sent)))
        if not passed:
            raise SystemExit(1)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        worker(*sys.argv[2:])
    else:
        main()
