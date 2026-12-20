"""Read the seven BTCUSDT training days in physical row order."""

import hashlib
import math
import random
import time
from itertools import groupby
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

_ROOT = (Path(__file__).resolve().parents[2] /
         "QuantitativeTrading/data/raw/crypto/aggTrades/BTCUSDT")
_COLUMNS = ["ts_ms", "price", "qty", "is_buyer_maker"]
_TYPES = [pa.int64(), pa.float64(), pa.float64(), pa.bool_()]


def files(days=7) -> list[Path]:
    if type(days) is not int or not 1 <= days <= 7:
        raise ValueError("days must be an integer in 1..7")
    return [_ROOT / f"2024-12-{day:02d}.parquet" for day in range(1, days + 1)]


def _checked(paths):
    allowed = files()
    last = -1
    for path in paths:
        index = allowed.index(Path(path).absolute())
        canonical = allowed[index]
        if index <= last or canonical.resolve() != canonical:
            raise ValueError("Expected distinct, ordered training files without links")
        last = index
        yield canonical


def dataset_version(paths):
    """Bind filenames, order, content and decoding convention to the sequence."""
    digest = hashlib.sha256(b"BTCUSDT/aggTrades/v1")
    for path in _checked(paths):
        digest.update(path.name.encode("ascii"))
        with path.open("rb") as stream:
            digest.update(hashlib.file_digest(stream, "sha256").digest())
    return digest.hexdigest()


def event_id(version, seq):
    if type(seq) is not int or seq < 0:
        raise ValueError("Expected nonnegative physical row number")
    return f"{version}:{seq}"


def _scaled(column, scale):
    values = column.to_numpy()
    integers = np.rint(values * scale)
    if not np.all((integers > 0) & (integers < 2**53) & (integers / scale == values)):
        raise ValueError(f"Expected positive trades exactly representable at scale {scale}")
    return integers.astype(np.int64).tolist()


def events(paths, batch_size=65536, start=0):
    """Yield (ts_ms, seq, price_ticks, qty_units, maker), skipping start rows."""
    if type(batch_size) is not int or batch_size < 1 or type(start) is not int or start < 0:
        raise ValueError("Expected positive batch_size and nonnegative start")
    seq = 0
    previous = -1
    for path in _checked(paths):
        with pq.ParquetFile(path) as reader:
            meta = reader.metadata
            if seq + meta.num_rows <= start:
                seq += meta.num_rows
                continue
            first = 0
            while seq + meta.row_group(first).num_rows <= start:
                seq += meta.row_group(first).num_rows
                first += 1
            for batch in reader.iter_batches(batch_size=batch_size, columns=_COLUMNS,
                                             row_groups=list(range(first, meta.num_row_groups))):
                if seq + len(batch) <= start:
                    seq += len(batch)
                    continue
                if seq < start:
                    batch = batch.slice(start - seq)
                    seq = start
                if batch.schema.types != _TYPES or any(c.null_count for c in batch.columns):
                    raise ValueError(f"Unexpected schema or null trades in {path.name}")
                timestamps = batch[0].to_numpy()
                if timestamps[0] < previous or np.any(timestamps[1:] < timestamps[:-1]):
                    raise ValueError(f"Nonmonotonic timestamps in {path.name}")
                previous = timestamps[-1]
                end = seq + len(batch)
                yield from zip(timestamps.tolist(), range(seq, end), _scaled(batch[1], 10),
                               _scaled(batch[2], 1000), batch[3].to_numpy(zero_copy_only=False).tolist(), strict=True)
                seq = end


def paced(source, speed=0, rate=0):
    """Replay by event-time multiplier or rows per second. Zero disables pacing."""
    if (not math.isfinite(speed) or not math.isfinite(rate) or speed < 0 or rate < 0
            or (speed and rate)):
        raise ValueError("Choose one finite nonnegative speed or rate")
    if not (rate or speed):
        yield from source
        return
    for index, row in enumerate(source):
        if index == 0:
            origin = time.monotonic()
            first = row[0]
        else:
            elapsed = index / rate if rate else (row[0] - first) / (1000 * speed)
            delay = origin + elapsed - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        yield row


def disorder(source, seed=42, stats=None):
    """Rotate sampled rows within each second and repeat sampled rows once.

    Carry fractional targets across buckets. A swap needs at least two rows,
    so sparse streams can end with a deficit of moved rows.
    """
    if stats is not None:
        stats.update(moved=0, repeated=0)
    rng = random.Random(seed)
    move_credit = duplicate_credit = 0
    for _, group in groupby(source, key=lambda row: row[0] // 1000):
        rows = list(group)
        size = len(rows)
        move_credit += size
        duplicate_credit += size
        moves = min(size, move_credit // 20)
        if moves >= 2:
            positions = rng.sample(range(size), moves)
            displaced = rows[positions[-1]]
            for position in positions:
                rows[position], displaced = displaced, rows[position]
            if stats is not None:
                stats["moved"] += moves
            move_credit -= moves * 20
        repeats, duplicate_credit = divmod(duplicate_credit, 100)
        if stats is not None:
            stats["repeated"] += repeats
        if repeats:
            duplicates = set(rng.sample(range(size), repeats))
            for index, row in enumerate(rows):
                yield row
                if index in duplicates:
                    yield row
        else:
            yield from rows
