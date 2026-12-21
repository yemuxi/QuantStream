# QuantStream

[English](README.md) · **简体中文** · [实验结果](reports/README.md)

QuantStream 将 BTCUSDT 聚合成交实时转换为 1 分钟和 5 分钟 K 线，并增量计算 **20 项量价因子**。它通过重复、乱序、迟到和进程中断实验，检验流式结果能否逐窗口对齐独立的 Polars 批量计算。

[![CI](https://github.com/yemuxi/QuantStream/actions/workflows/tests.yml/badge.svg)](https://github.com/yemuxi/QuantStream/actions/workflows/tests.yml)
[![Python 3.11](https://img.shields.io/badge/Python-3.11-green)](pyproject.toml)
[![20 streaming factors](https://img.shields.io/badge/Streaming%20factors-20-yellow)](reports/verify_7d.json)
[![Stack](https://img.shields.io/badge/Stack-Kafka%20%7C%20ClickHouse%20%7C%20Polars%20%7C%20FastAPI-orange)](#系统架构)

## 系统架构

![QuantStream 实时行情、历史回放与 Kafka 集成架构](docs/architecture-zh.png)

三条处理路径共用[事件时间计算引擎](quantstream/pipeline.py)。[Polars 参考实现](quantstream/reference.py)独立读取原始 Parquet 文件。API 和看板读取已验证的历史快照，在线客户端输出已关闭窗口并在本地归档成交。

## 实测结果

| 实验 | 结果 | 证据 |
|---|---|---|
| 七天回放 | 12,339,519 条成交生成 10,080 根一分钟线和 2,016 根五分钟线 | [回放报告](reports/verify_7d.json) |
| 重复与乱序 | 插入 123,395 条重复记录，移动 616,974 条记录，20 项因子逐窗对账通过 | [对账报告](reports/verify_7d_disorder.json) |
| 故障恢复 | 消费者两次强制退出，ClickHouse 一次停机，最终提交 731,065 条成交 | [故障演练](reports/outage.json) |
| 在线行情 | 1,802 秒内取得 26,113 个连续 ID，主动断线后 5.72 秒恢复，补齐 127 条成交 | [采集报告](reports/live_75e4d92.json) |
| 五轮本地压测 | 稳定吞吐中位数 641,755 条/秒，单次 Stream.push 的 P99 中位数 2.0 微秒 | [压测报告](reports/metrics.json) |

吞吐含 Parquet 解码，延迟只统计引擎单次调用，两者均不含网络和数据库写入。

## 无需历史数据的快速开始

```powershell
git clone https://github.com/yemuxi/QuantStream.git
cd QuantStream
py -3.11 -m venv .venv
.venv/Scripts/Activate.ps1
python -m pip install -r requirements.lock
python -m pytest -q
python -m quantstream --help
```

合成数据测试与已提交的实验报告核对可离线运行。缺少本地归档或训练数据时，相应用例会跳过。直接运行 `python -m quantstream.online --duration 1800` 可接入公开行情，无需交易账户，不会下单。

## 五分钟演示

准备好下方所述的历史文件后运行以下命令。

```powershell
python -m quantstream verify
python -m quantstream verify --inject
```

本地数据目录为相邻项目的 `../QuantitativeTrading/data/raw/crypto/aggTrades/BTCUSDT/`，只读 2024-12-01.parquet 至 2024-12-07.parquet。文件依次包含 ts_ms Int64、price Float64、qty Float64、is_buyer_maker Boolean。时间有序，每日一个文件。仓库不分发数据。CI 运行合成数据测试，缺少训练文件或回放产物时跳过相关本地测试。

| 时间 | 现场操作和观察 |
|---|---|
| 0–1 分钟 | 打开 reports/verify_7d.json，解释第一分钟 384 笔、43.616 BTC、VWAP 96451.700857。 |
| 1–2 分钟 | 运行 `python -m quantstream demo`。第一小时中延后一笔，关闭后重开 SQLite，重复投递一笔。检查修正版本与 Polars 的 60 和 12 个窗口。 |
| 2–3 分钟 | 运行 `python -m pytest tests/test_recovery.py -q`，展示进程在未提交事务内退出、恢复损坏快照和封存失败重试。 |
| 3–4 分钟 | 对照 reports/verify_7d_disorder.json 和 reports/outage.json。说明重放造成的物理重复怎样通过逻辑键和版本消除。 |
| 4–5 分钟 | 运行 `python -m quantstream serve`，打开 [API 文档](http://127.0.0.1:8000/docs) 查看因子、质量和 Parquet 导出。展示压测的计时边界。 |

## 数据语义

- 历史 ID 由文件指纹和从零开始的物理行号确定，同毫秒按行号定序。在线以交易所聚合成交 ID 连续性为准。聚合成交条数不同于底层撮合笔数。
- UTC 左闭右开，水位线为最大成交时间减 2 秒。价格、数量、金额的整数尺度分别为 10、1000、10000。买方为挂单方时计主动卖量。无成交窗口不补柱。文件末尾强制结算，可用时间不早于收盘。实时回调只推已关闭窗口，订阅首窗可能缺少开始部分。
- 因子按周期各自维护 20 根窗口。ret、log_ret 使用上一收盘。sma、ema、std、maximum、minimum、deviation、zscore 采用收盘，标准差为总体标准差，EMA 从首价递推。momentum 比较 20 根前的价格。rv 为对数收益平方和开方，correlation 为简单收益与成交量的相关系数。rolling_vwap、vwap_deviation、volume_ratio 衡量滚动量价。intensity、buy_ratio、imbalance、avg_size 为每秒条数、主动买占比、净买占比和均量。amihud 为绝对收益除以成交额的滚动平均。预热不足或分母为零时输出 null。
- 比较完整窗口键、重复、空值位置和逐列误差。定点字段在整数刻度核对，浮点容差为 1e-9 + 1e-7 × |参考值|。独立批量参考不计算到达时间，乱序可能延迟可用时间。
- 七天验证用内存 Stream。SQLite Journal 单写入者按连续到达序号持久化输入、检查点和版本化输出，超时迟到回到更早快照，按事件时间重算。finish 后封存。损坏快照可回退，整个数据库损坏需另行备份。Docker 集成另用 SQLite 保存 Kafka 位置，ClickHouse 持久化后才确认。全量七天没有逐条写入 SQLite。

## 复现实验

```powershell
docker compose up -d --wait
python -m quantstream integration
python -m quantstream integration --clickhouse-outage
python ops/check_monitor.py
python -m quantstream benchmark
python -m quantstream.online --duration 1800
python -m quantstream.online --validate reports/live_feed_report.json
```

停机选项会短暂停止本项目的 ClickHouse 并重启，仅在隔离的演示环境运行。每次集成新建 Kafka 主题，复跑会增加存储。单品种使用一个分区，同一数据集避免并发写。监控检查需 8000 空闲，结束会关闭临时 API。持续展示可再次启动 serve。[Grafana](http://127.0.0.1:13000/d/quantstream) 与 [Prometheus](http://127.0.0.1:19090) 展示验证快照，吞吐取自独立压测。默认本机演示账号见 docker-compose.yml。停止容器用 `docker compose stop`。

在线可用 `--proxy` 指定本机 HTTP 代理。WebSocket 断线后用 REST 逐页补齐，归档位于 .runtime/live。validate 重新检查连续 ID、来源和修复范围，并运行因子计算。七天查询 API 使用历史快照。

```python
from quantstream.sdk import QuantClient

with QuantClient() as client:
    print(client.quality())
    print(client.latest_factors(interval_min=5))
    client.bars(limit=10080).write_parquet("bars.parquet")
```

## 重绘架构图

[Python 绘图脚本](docs/draw_architecture.py)使用 Matplotlib。中文图需安装微软雅黑、苹方、思源黑体、黑体或 Noto Sans CJK SC。只生成英文图时可加 `--lang en`。

```powershell
python -m pip install -r docs/requirements.txt
python docs/draw_architecture.py
```
