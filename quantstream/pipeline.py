"""Event-time bars. Each instance belongs to one symbol and dataset version."""
from dataclasses import asdict, dataclass

from .factors import FactorEngine


@dataclass
class Minute:
    ts_ms: int
    first: tuple
    last: tuple
    opening: int
    high: int
    low: int
    closing: int
    volume: int = 0
    amount: int = 0
    buy: int = 0
    count: int = 0

    @classmethod
    def new(cls, start, key, price):
        return cls(start, key, key, price, price, price, price)

    def add(self, ts, seq, price, size, maker):
        key = (ts, seq)
        if key < self.first:
            self.first, self.opening = key, price
        if key > self.last:
            self.last, self.closing = key, price
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.volume += size
        self.amount += price * size
        if not maker:
            self.buy += size
        self.count += 1

    def merge(self, other):
        self.high = max(self.high, other.high)
        self.low = min(self.low, other.low)
        self.closing, self.last = other.closing, other.last
        self.volume += other.volume
        self.amount += other.amount
        self.buy += other.buy
        self.count += other.count

    def row(self, interval, symbol, available, revision):
        return dict(symbol=symbol, ts_ms=self.ts_ms, interval_min=interval,
                    open=self.opening/10, high=self.high/10, low=self.low/10,
                    close=self.closing/10, volume=self.volume/1000,
                    amount=self.amount/10000, buy_volume=self.buy/1000,
                    sell_volume=(self.volume-self.buy)/1000, event_count=self.count,
                    vwap=self.amount/(10*self.volume), revision=revision,
                    available_ms=max(available, self.ts_ms + interval*60000))


class LateTrade(ValueError):
    """Rollback to a checkpoint before this window and replay the journal."""


class Stream:
    def __init__(self, symbol='BTCUSDT', lateness=2000, revision=1):
        self.symbol = symbol
        self.lateness = lateness
        self.revision = revision
        self.high_time = -1
        self.closed_until = 0
        self.minutes = {}
        self.five = None
        self.engines = {i: FactorEngine() for i in (1, 5)}
        self.frontier = -1
        self.pending = set()
        self.duplicates = self.invalid = 0
        self.next_close = float('inf')

    def push(self, event):
        ts, seq, price, size, maker = event
        if seq < 0 or ts < 0 or price <= 0 or size <= 0 or type(maker) is not bool:
            self.invalid += 1
            return []
        if seq <= self.frontier or seq in self.pending:
            self.duplicates += 1
            return []
        start = ts - ts % 60000
        if start < self.closed_until or start + 60000 <= self.high_time-self.lateness:
            raise LateTrade(start)
        if seq == self.frontier + 1:
            self.frontier = seq
            while self.pending and self.frontier + 1 in self.pending:
                self.frontier += 1
                self.pending.remove(self.frontier)
        else:
            self.pending.add(seq)
        self.high_time = max(ts, self.high_time)
        if start not in self.minutes:
            self.minutes[start] = Minute.new(start, (ts, seq), price)
            self.next_close = min(self.next_close, start + 60000)
        self.minutes[start].add(*event)
        if self.next_close <= self.high_time-self.lateness:
            return self._close(self.high_time-self.lateness)
        return []

    def _emit(self, bar, interval):
        row = bar.row(interval, self.symbol, self.high_time, self.revision)
        row.update(self.engines[interval].update(row))
        return row

    def _close(self, watermark):
        rows = []
        for start in sorted(self.minutes):
            if start+60000 > watermark:
                break
            bar = self.minutes.pop(start)
            self.closed_until = start+60000
            rows.append(self._emit(bar, 1))
            bucket = start-start%300000
            if self.five and self.five.ts_ms != bucket:
                rows.append(self._emit(self.five, 5))
                self.five = None
            if self.five is None:
                self.five = bar
                self.five.ts_ms = bucket
            else:
                self.five.merge(bar)
        if self.five and self.five.ts_ms + 300000 <= watermark:
            rows.append(self._emit(self.five, 5))
            self.five = None
        self.next_close = min((s+60000 for s in self.minutes), default=float('inf'))
        if self.five:
            self.next_close = min(self.next_close, self.five.ts_ms+300000)
        return rows

    def finish(self):
        return self._close(float('inf'))

    def snapshot(self):
        return dict(version=1, symbol=self.symbol, lateness=self.lateness,
                    revision=self.revision, high_time=self.high_time, closed_until=self.closed_until,
                    frontier=self.frontier, pending=sorted(self.pending), invalid=self.invalid,
                    duplicates=self.duplicates, minutes=[asdict(m) for m in self.minutes.values()],
                    five=asdict(self.five) if self.five else None,
                    engines={str(k): v.snapshot() for k,v in self.engines.items()})

    @classmethod
    def restore(cls, state):
        if state['version'] != 1:
            raise ValueError('Incompatible stream checkpoint')
        obj = cls(state['symbol'], state['lateness'], state['revision'])
        for k in ('frontier','high_time','closed_until','invalid','duplicates'):
            setattr(obj,k,state[k])
        obj.pending = set(state['pending'])
        def unpack(row):
            return Minute(**(row | dict(first=tuple(row['first']),last=tuple(row['last']))))
        obj.minutes = {m['ts_ms']: unpack(m) for m in state['minutes']}
        obj.five = unpack(state['five']) if state['five'] else None
        obj.engines = {int(k):FactorEngine.restore(v) for k,v in state['engines'].items()}
        obj._close(-1)
        return obj
