from collections import Counter
from itertools import islice

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantstream import replay


@pytest.fixture
def daily(tmp_path, monkeypatch):
    monkeypatch.setattr(replay, "_ROOT", tmp_path.resolve())
    paths = replay.files(2)
    for day, path in enumerate(paths):
        pq.write_table(pa.table({
            "ts_ms": [day * 1000 + i // 4 for i in range(13)],
            "price": [100 + i / 10 for i in range(13)],
            "qty": [(i + 1) / 1000 for i in range(13)],
            "is_buyer_maker": [bool(i % 2) for i in range(13)],
        }), path, row_group_size=7)
    return paths


def test_physical_order_resume(daily):
    expected = [(day * 1000 + i // 4, day * 13 + i, 1000 + i, i + 1, bool(i % 2))
                for day in range(2) for i in range(13)]
    for start in range(28):
        assert list(replay.events(daily, batch_size=3, start=start)) == expected[start:]
    assert list(replay.events(daily)) == expected
    assert list(map(type, next(replay.events(daily)))) == [int, int, int, int, bool]


def test_version_binding(daily):
    version = replay.dataset_version(daily)
    assert version == replay.dataset_version(iter(daily))
    assert version != replay.dataset_version(daily[:1])
    assert replay.event_id(version, 0) != replay.event_id(version, 1)
    daily[1].write_bytes(daily[0].read_bytes())
    changed = replay.dataset_version(daily)
    assert replay.event_id(version, 0) != replay.event_id(changed, 0)


@pytest.mark.parametrize("name,value", [
    ("price", 1.01), ("qty", 0.0001), ("qty", float("nan")),
    ("price", float("inf")), ("is_buyer_maker", None), ("ts_ms", -5),
])
def test_invalid_trades(daily, name, value):
    data = pq.read_table(daily[0]).to_pydict()
    data[name][1] = value
    pq.write_table(pa.table(data), daily[0])
    with pytest.raises(ValueError):
        list(replay.events(daily))


def test_paths_and_limits(daily):
    for days in [0, 8, True, 1.2]:
        with pytest.raises(ValueError):
            replay.files(days)
    for paths in [daily[::-1], daily * 2, [daily[0].with_name("other.parquet")]]:
        with pytest.raises(ValueError):
            replay.dataset_version(paths)
        with pytest.raises(ValueError):
            list(replay.events(paths))
    for args in [{"batch_size": 0}, {"start": -1}]:
        with pytest.raises(ValueError):
            list(replay.events(daily, **args))


def test_pacing(monkeypatch):
    sleeps = []
    monkeypatch.setattr(replay.time, "monotonic", lambda: 10 + sum(sleeps))
    monkeypatch.setattr(replay.time, "sleep", sleeps.append)
    rows = [(1000,), (1000,), (2000,)]
    assert list(replay.paced(rows)) == rows
    assert not sleeps
    assert list(replay.paced(rows, speed=2)) == rows
    assert sleeps == [0.5]
    sleeps.clear()
    assert list(replay.paced(rows, rate=4)) == rows
    assert sleeps == [0.25, 0.25]
    for args in [dict(speed=-1), dict(rate=float("nan")), dict(rate=10, speed=1)]:
        with pytest.raises(ValueError):
            list(replay.paced(rows, **args))


def test_disorder():
    rows = [(i * 10, i) for i in range(500)]
    result = list(replay.disorder(iter(rows)))
    assert result == list(replay.disorder(rows, seed=42))
    assert result != list(replay.disorder(rows, seed=43))
    assert [row[0] // 1000 for row in result] == [i // 101 for i in range(505)]
    assert Counter(Counter(result).values()) == {1: 495, 2: 5}
    assert sum(a != b for a, b in zip(rows, dict.fromkeys(result), strict=True)) == 25


def test_real_training_prefix():
    paths = replay.files()
    if not paths[0].is_file():
        pytest.skip("Local training files unavailable")
    assert list(islice(replay.events(paths, batch_size=2), 3)) == [
        (1733011205575, 0, 964752, 62, False),
        (1733011205635, 1, 964751, 39, True),
        (1733011205660, 2, 964752, 2, False),
    ]
