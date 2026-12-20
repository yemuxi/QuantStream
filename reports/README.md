# Experiment results · 实验结果

[English](../README.md) · [简体中文](../README.zh-CN.md)

The JSON files capture local experiments. Source trades, live archives, databases and machine-specific paths are excluded. The results describe this dataset and machine. Throughput will vary with hardware and workload.

以下为本地实验的实测记录。仓库不分发原始成交、在线归档、数据库或本机绝对路径。性能数据仅适用于本次数据集和运行环境。

| Report · 报告 | Check · 核验内容 |
|---|---|
| [Replay](verify_7d.json) | BTCUSDT, 1–7 Dec 2024 UTC. Compare keys, warm-up nulls and 30 fields per window. 七天回放逐窗对齐键、预热空值和 30 个字段。 |
| [Injected events](verify_7d_disorder.json) | Repeat 1% of trades and rotate approximately 5% within one-second groups. 约 1% 重复及 5% 秒内移位。 |
| [Availability](availability.json) | Of 12,096 windows, 492 became available later, by at most 987 ms. 492 个窗口延后，未提前。 |
| [Failure drill](outage.json) | Consumer exits at offsets 25,000 and 50,000. Compare logical rows after retries. 两次消费者进程中断，核对数据库重试后的逻辑记录。 |
| [Live capture](live_75e4d92.json) · [Validation](live_validation.json) | Verify contiguous exchange IDs and the 127 REST repairs. 成交 ID 连续，回补缺口 127 条。 |
| [Benchmark](metrics.json) | Five separate Python processes. Recovery includes restoring a JSON snapshot and replaying the second half of the day. 五个独立进程，恢复耗时含读取快照和后半日重放。 |
| [Monitoring](monitor.json) | Historical replay metrics from FastAPI, Prometheus and Grafana. 历史快照的接口与面板查询核验。 |

The tests check the saved results offline. Reproducing the full replay requires the original Parquet files. For the live experiment, a new capture will have different IDs and timings.

可通过 `python -m pytest tests/test_evidence.py -q` 离线核对报告。完整复算需要原始 Parquet 文件。重新采集在线行情时，成交 ID 与耗时会随市场和网络变化。
