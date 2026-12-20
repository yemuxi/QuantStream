"""Durable local event journal, versioned bars and replayable checkpoints."""
import json
import sqlite3
import zlib


from .pipeline import LateTrade, Stream


class Journal:
    def __init__(self, path, version):
        self.db = sqlite3.connect(path)
        self.db.executescript("""
          PRAGMA journal_mode=WAL;
          CREATE TABLE IF NOT EXISTS metadata(version TEXT PRIMARY KEY);
          CREATE TABLE IF NOT EXISTS sealed(id INTEGER PRIMARY KEY);
          CREATE TABLE IF NOT EXISTS trades(seq INTEGER PRIMARY KEY, ts INTEGER,
              price INTEGER, size INTEGER, maker INTEGER);
          CREATE INDEX IF NOT EXISTS bytime ON trades(ts,seq);
          CREATE TABLE IF NOT EXISTS checkpoints(pos INTEGER PRIMARY KEY, high INTEGER, state BLOB);
          CREATE TABLE IF NOT EXISTS bars(period INTEGER, ts INTEGER, revision INTEGER,
              payload TEXT, PRIMARY KEY(period,ts,revision));
        """)
        self.version = 'qs-v1:' + version
        with self.db:
            saved = self.db.execute('SELECT version FROM metadata').fetchone()
            if saved and saved[0] != self.version:
                raise ValueError("Wrong dataset or configuration")
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES (?)",(self.version,))
        self._recover()

    def _recover(self):
        self.stream, self.position = self._restore()
        self._replay(self.position)
        latest = self.db.execute("SELECT MAX(revision) FROM bars").fetchone()[0] or 1
        self.stream.revision = max(self.stream.revision, latest)

    def _restore(self, before=None):
        for pos, high, payload in self.db.execute(
                'SELECT * FROM checkpoints WHERE high < ? ORDER BY pos DESC',
                (before if before is not None else 2**63-1,)):
            try:
                stream = Stream.restore(json.loads(zlib.decompress(payload)))
                if stream.high_time == high and stream.frontier == pos-1 and set(stream.engines) == {1, 5}:
                    return stream, pos
            except (IndexError, AttributeError, ArithmeticError, zlib.error, ValueError, KeyError, TypeError, UnicodeError):
                continue
        return Stream(), 0

    def _replay(self, position, correction=False):
        rows = []
        order = 'ts,seq' if correction else 'seq'
        for ts,seq,p,q,m in self.db.execute(
                f'SELECT ts,seq,price,size,maker FROM trades WHERE seq >= ? ORDER BY {order}',(position,)):
            self.position = max(self.position,seq+1)
            try:
                rows.extend(self.stream.push((ts,seq,p,q,bool(m))))
            except LateTrade:
                self.stream, self.position = self._restore(0)
                return self._replay(0, True)
        return rows

    def _publish(self, rows):
        self.db.executemany('INSERT OR IGNORE INTO bars VALUES (?,?,?,?)',
            ((b['interval_min'], b['ts_ms'], b['revision'], json.dumps(b)) for b in rows))

    def _save(self):
        blob = zlib.compress(json.dumps(self.stream.snapshot()).encode())
        self.db.execute('INSERT OR REPLACE INTO checkpoints VALUES (?,?,?)',
                        (self.position,self.stream.high_time,blob))

    def append(self, batch):
        """Input in arrival order, with a contiguous local journal sequence."""
        rows = []
        try:
            with self.db:
                if self.db.execute("SELECT 1 FROM sealed").fetchone():
                    raise ValueError("Journal already finalized")
                for event in batch:
                    ts,seq,p,q,m = event
                    if ts < 0 or p <= 0 or q <= 0 or type(m) is not bool:
                        raise ValueError("Invalid event")
                    if seq < self.position:
                        saved = self.db.execute('SELECT ts,price,size,maker FROM trades WHERE seq=?',(seq,)).fetchone()
                        if saved != (ts,p,q,m):
                            raise ValueError('Conflicting duplicate')
                        continue
                    if seq != self.position:
                        raise ValueError('Non-contiguous journal input')
                    self.db.execute('INSERT INTO trades VALUES (?,?,?,?,?)',(seq,ts,p,q,m))
                    self.position += 1
                    try:
                        rows.extend(self.stream.push(event))
                    except LateTrade as error:
                        self._publish(rows)
                        revision = self.stream.revision + 1
                        available = self.stream.high_time
                        self.stream, pos = self._restore(error.args[0])
                        self.db.execute('DELETE FROM checkpoints WHERE pos>?',(pos,))
                        self.stream.revision = revision
                        rows = self._replay(pos,True)
                        for row in rows:
                            row['available_ms'] = max(available,row['available_ms'])
                self._publish(rows)
                self._save()
        except Exception:
            self._recover()
            raise

    def finish(self):
        try:
            with self.db:
                self._publish(self.stream.finish())
                self.db.execute("INSERT OR IGNORE INTO sealed VALUES (1)")
        except Exception:
            self._recover()
            raise
        return [json.loads(row[0]) for row in self.db.execute(
            'SELECT payload FROM bars JOIN (SELECT period,ts,max(revision) revision FROM bars GROUP BY period,ts) USING(period,ts,revision) ORDER BY period,ts')]

    def close(self):
        self.db.close()
