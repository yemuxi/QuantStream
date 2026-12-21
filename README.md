# QuantStream

**English** · [简体中文](README.zh-CN.md) · [Experiment results](reports/README.md)

QuantStream turns BTCUSDT aggregate trades into one- and five-minute bars and **20 streaming factors**. It tests whether the outputs still match an independent Polars calculation after duplicates, out-of-order events, late corrections and process failures.

[![CI](https://github.com/yemuxi/QuantStream/actions/workflows/tests.yml/badge.svg)](https://github.com/yemuxi/QuantStream/actions/workflows/tests.yml)
[![Python 3.11](https://img.shields.io/badge/Python-3.11-green)](pyproject.toml)
[![20 streaming factors](https://img.shields.io/badge/Streaming%20factors-20-yellow)](reports/verify_7d.json)
[![Stack](https://img.shields.io/badge/Stack-Kafka%20%7C%20ClickHouse%20%7C%20Polars%20%7C%20FastAPI-orange)](#architecture)

## Architecture

![QuantStream event-time architecture for live trades, replay and Kafka](docs/architecture-en.png)

All three paths use the same [event-time engine](quantstream/pipeline.py). The [Polars reference](quantstream/reference.py) reads the original Parquet files independently. The API and dashboard serve a verified historical snapshot. The live client emits closed windows and archives trades locally.

## Measured results

| Experiment | Result | Evidence |
|---|---|---|
| Seven-day replay | 12,339,519 trades → 10,080 one-minute and 2,016 five-minute bars | [Replay](reports/verify_7d.json) |
| Disorder and duplication | 616,974 moved records and 123,395 duplicates. All 20 factors passed the comparison. | [Window checks](reports/verify_7d_disorder.json) |
| Recovery | Three consumer processes, two abrupt exits, one ClickHouse outage and 731,065 committed trades | [Failure drill](reports/outage.json) |
| Live feed | 26,113 consecutive trade IDs over 1,802 seconds. REST filled a 127-trade gap in a 5.72-second recovery. | [Capture](reports/live_75e4d92.json) |
| Five local runs | Median steady throughput of 641,755 trades/s. Median per-run P99 of 2.0 μs for Stream.push. | [Benchmark](reports/metrics.json) |

Throughput includes Parquet decoding. Latency measures one engine call. Both exclude network and database writes.

## Quick start without market files

```powershell
git clone https://github.com/yemuxi/QuantStream.git
cd QuantStream
py -3.11 -m venv .venv
.venv/Scripts/Activate.ps1
python -m pip install -r requirements.lock
python -m pytest -q
python -m quantstream --help
```

Synthetic tests and checks against committed reports run offline. Tests that need local captures or training files skip when these inputs are unavailable. To try the live feed without historical files, run `python -m quantstream.online --duration 1800`. This uses public market data only and places no orders.

## Replay with historical files

The training files are read-only inputs at ../QuantitativeTrading/data/raw/crypto/aggTrades/BTCUSDT/2024-12-DD.parquet for DD from 01 through 07. Each contains sorted ts_ms, price, qty and is_buyer_maker columns. No market files are included. CI can run the synthetic tests without them.

```powershell
python -m quantstream verify
python -m quantstream verify --inject
python -m quantstream demo
python -m quantstream benchmark
python -m quantstream serve
```

The [local API](http://127.0.0.1:8000/docs) serves the verified historical snapshot. Query bars, factors, raw trades, factor definitions and quality. Ranges are UTC milliseconds with an exclusive end. Use format=parquet or the Python SDK.

```python
from quantstream.sdk import QuantClient

with QuantClient() as client:
    print(client.latest_factors(interval_min=5))
    client.bars(limit=10080).write_parquet("bars.parquet")
```

## Five-minute walkthrough

1. Explain the first row in reports/verify_7d.json. The 384 aggregate messages represent 43.616 BTC with a VWAP of 96451.700857.
2. Run demo. A delayed first-minute trade triggers a revision after a restart with one duplicate. Check 60 one-minute and 12 five-minute results against Polars.
3. Run pytest tests/test_recovery.py to demonstrate an abrupt exit during a transaction, damaged snapshots and failed finalization.
4. Show the two consumer exits and the difference between physical rows and logical keys in reports/outage.json.
5. Query factors using the SDK. Explain the timing boundaries in reports/metrics.json before quoting the benchmark.

## Semantics and experiments

Historical keys combine the dataset fingerprint and physical sequence. Exchange aggregate IDs drive online deduplication and gap repair. A two-second watermark closes nonempty, left-inclusive UTC windows. Price ticks, size units and turnover use scales 10, 1000 and 10000. Online startup can leave a partial first candle. Each interval maintains its own 20-bar state. Undefined ratios and warm-up values stay null. The reference compares unique keys, null positions, fixed-point quantities and floating errors within 1e-9 + 1e-7 times the reference magnitude.

The seven-day replay uses memory. A separate single-writer SQLite journal stores events, snapshots and revisions for late corrections and process recovery. The Docker drill uses one partition for one symbol, SQLite consumer checkpoints, versioned ClickHouse reads and a rebuildable Redis cache. Each run creates a topic. Do not run concurrent writers for the same dataset.

```powershell
docker compose up -d --wait
python -m quantstream integration
python -m quantstream integration --clickhouse-outage
python ops/check_monitor.py
python -m quantstream.online --duration 1800
python -m quantstream.online --validate reports/live_feed_report.json
```

Use the outage option only on this isolated Compose stack. It briefly stops and restarts ClickHouse. Free port 8000 before the monitoring check. For ongoing visualization restart serve and visit [Grafana](http://127.0.0.1:13000/d/quantstream). The dashboard shows historical data. Stop services with docker compose stop. The optional --proxy flag accepts a local HTTP proxy. The online validator checks archived IDs, transport provenance and REST ranges, then recomputes streaming factors.

## Regenerate the diagrams

The [Python script](docs/draw_architecture.py) draws both PNGs with Matplotlib. For Chinese labels, install Microsoft YaHei, PingFang SC, Source Han Sans SC, SimHei or Noto Sans CJK SC. Pass `--lang en` to generate only the English version.

```powershell
python -m pip install -r docs/requirements.txt
python docs/draw_architecture.py
```
