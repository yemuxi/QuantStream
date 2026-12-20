import pytest

from quantstream.benchmark import measure


def test_replay_and_checkpoint():
    rows = [(i * 30000, i, 100 + i, 10, False) for i in range(301)]
    result = measure(lambda start: iter(rows[start:]), len(rows))
    assert result["trades"] == 301
    assert result["warmup_trades"] == 30
    assert result["peak_rss_bytes"] > 0
    assert result["stable_throughput_eps"] > 0
    assert result["throughput_eps"] > 0
    times = list(result["push_latency_us"].values())
    assert times == sorted(times) and times[-1] > 0
    recovery = result["recovery"]
    assert recovery["output_and_state_match"]
    assert recovery["replayed"] == 151
    assert recovery["recovery_ms"] >= recovery["restore_ms"] > 0


def test_corrupted_tail():
    def source(start):
        for i in range(start, 20):
            yield i, i, 10 + start, 1, True

    with pytest.raises(RuntimeError, match="Recovery differs"):
        measure(source, 20)
