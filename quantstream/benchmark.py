"""Run from the repository root with python -m quantstream.benchmark."""

import hashlib
import json
import os
import platform
import subprocess
import sys
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

import numpy as np
import psutil
import pyarrow.parquet as pq

from .pipeline import Stream
from .replay import dataset_version, events, files


def _guard():
    if Path(".runtime/STOP").exists():
        raise RuntimeError("Stopped by quota guard")


def _peak_bytes():
    if sys.platform == "win32":
        return psutil.Process().memory_info().peak_wset
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (
        1 if sys.platform == "darwin" else 1024)


def _encode(value):
    return json.dumps(value, allow_nan=False, sort_keys=True).encode()


def _recover(source, count, expected, state):
    split = count // 2
    stream = Stream()
    rows = []
    for event in islice(source(0), split):
        rows.extend(stream.push(event))
    with TemporaryDirectory(dir=".") as directory:
        checkpoint = Path(directory) / "checkpoint.json"
        start = perf_counter_ns()
        checkpoint.write_bytes(_encode(stream.snapshot()))
        saved = perf_counter_ns()
        del stream
        restart = perf_counter_ns()
        restored = Stream.restore(json.loads(checkpoint.read_bytes()))
        loaded = perf_counter_ns()
        offset = restored.frontier + 1
        if offset != split:
            raise RuntimeError("Checkpoint offset mismatch")
        for event in source(offset):
            rows.extend(restored.push(event))
        rows.extend(restored.finish())
        end = perf_counter_ns()
    if _encode(rows) != expected or _encode(restored.snapshot()) != state:
        raise RuntimeError("Recovery differs from uninterrupted replay")
    return dict(offset=offset, replayed=count-offset, save_ms=(saved-start)/1e6,
                restore_ms=(loaded-restart)/1e6, recovery_ms=(end-restart)/1e6,
                output_and_state_match=True)


def measure(source, count):
    """source(offset) must return a fresh iterator over the remaining input."""
    if count < 2:
        raise ValueError("Need at least two trades")
    warmup = max(1, count // 10)
    latency = np.empty(count, dtype=np.int64)
    stream = Stream()
    rows = []
    seen = 0
    start = perf_counter_ns()
    for seen, event in enumerate(source(0), 1):
        if seen % 65536 == 0:
            _guard()
        before = perf_counter_ns()
        emitted = stream.push(event)
        latency[seen-1] = perf_counter_ns() - before
        rows.extend(emitted)
        if seen == warmup:
            ready = perf_counter_ns()
    rows.extend(stream.finish())
    end = perf_counter_ns()
    peak = _peak_bytes()
    if (seen != count or stream.frontier != count-1 or stream.invalid or
            stream.duplicates or stream.pending or
            sum(r["event_count"] for r in rows if r["interval_min"] == 1) != count):
        raise RuntimeError("Incomplete replay")
    expected = _encode(rows)
    _guard()
    recovery = _recover(source, count, expected, _encode(stream.snapshot()))
    return dict(pid=os.getpid(), trades=count, bars=len(rows), elapsed_s=(end-start)/1e9,
                throughput_eps=count*1e9/(end-start), warmup_trades=warmup,
                stable_throughput_eps=(count-warmup)*1e9/(end-ready),
                push_latency_us=dict(zip(("p50", "p95", "p99", "p99.9"),
                                         np.percentile(latency, [50, 95, 99, 99.9])/1000)),
                peak_rss_bytes=peak, recovery=recovery,
                output_sha256=hashlib.sha256(expected).hexdigest())


def _worker():
    paths = files(1)
    count = pq.read_metadata(paths[0]).num_rows
    return measure(lambda offset: events(paths, start=offset), count)


def _report():
    paths = files(1)
    version = dataset_version(paths)
    started = datetime.now(timezone.utc).isoformat()
    source_hashes = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                     for p in Path("quantstream").glob("*.py")}
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    runs = []
    for _ in range(5):
        _guard()
        runs.append(json.loads(subprocess.check_output(
            [sys.executable, "-m", "quantstream.benchmark", "--worker"])))
    if len({r["output_sha256"] for r in runs}) != 1 or dataset_version(paths) != version:
        raise RuntimeError("Inconsistent replay or dataset")
    summary = {key: median(r[key] for r in runs)
               for key in ("throughput_eps", "stable_throughput_eps")}
    summary["push_latency_us"] = {p: median(r["push_latency_us"][p] for r in runs)
                                  for p in runs[0]["push_latency_us"]}
    summary["recovery_ms"] = median(r["recovery"]["recovery_ms"] for r in runs)
    return dict(started_utc=started, git_head_at_start=commit, source_sha256=source_hashes,
                python=sys.version, platform=platform.platform(), cpu=platform.processor(),
                dataset=paths[0].name, dataset_version=version, symbol="BTCUSDT",
                method="Five serial fresh processes. Unpaced Parquet decode through Stream.finish "
                       "including per-trade instrumentation. Stable excludes first 10% by count. "
                       "Latency times every Stream.push only. Process peak RSS through finish. "
                       "Recovery times JSON checkpoint read and restore plus second half replay "
                       "through finish in the same process. No external sink.",
                median=summary, max_peak_rss_bytes=max(r["peak_rss_bytes"] for r in runs),
                runs=runs)


if __name__ == "__main__":
    _guard()
    if sys.argv[1:] == ["--worker"]:
        print(json.dumps(_worker(), allow_nan=False))
    elif sys.argv[1:]:
        raise SystemExit("Usage: python -m quantstream.benchmark")
    else:
        report = _report()
        _guard()
        target = Path("reports/metrics.json")
        target.parent.mkdir(exist_ok=True)
        temporary = target.with_suffix(".json.tmp")
        temporary.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf8")
        temporary.replace(target)
        print(json.dumps(report["median"]))
