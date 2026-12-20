import subprocess
import sys

import pytest

from quantstream.pipeline import Stream
from quantstream.recovery import Journal


def tape(n):
    return [(i*60000+3000, i, 960000+i, i+1, bool(i%2)) for i in range(n)]


def baseline(events):
    s = Stream()
    rows = [row for event in sorted(events) for row in s.push(event)]
    rows += s.finish()
    return sorted(rows, key=lambda r:(r["interval_min"], r["ts_ms"]))


def test_crash_mid_transaction(tmp_path):
    db = tmp_path/"journal"
    events = tape(65)
    script = f"""
import os, sys
from quantstream.recovery import Journal
j = Journal(sys.argv[1], "a")
j.append({events[:30]!r})
def interrupted():
    yield from {events[30:45]!r}
    os._exit(37)
j.append(interrupted())
"""
    assert subprocess.run([sys.executable,"-c",script,str(db)]).returncode == 37
    j = Journal(db,"a")
    assert j.position == 30
    j.append(events[29:])
    assert j.finish() == baseline(events)
    j.close()
    j = Journal(db,"a")
    assert j.finish() == baseline(events)
    with pytest.raises(ValueError):
        j.append(events)
    j.close()


def test_late_corrupt_and_correct_again(tmp_path):
    db = tmp_path/"journal"
    events = tape(80)
    j = Journal(db,"a")
    j.append(events[:10])
    j.append(events[10:])
    for k in (2,3):
        extra = (20*60000+2000+k,len(events),910000,5,True)
        events.append(extra)
        j.append([extra])
        assert j.stream.revision == k
        with j.db:
            j.db.execute("UPDATE checkpoints SET state=x'ff' WHERE pos>10")
        j.close()
        j = Journal(db,"a")
        assert j.position == len(events)
        assert j.stream.revision == k
    rows = j.finish()
    assert max(r["revision"] for r in rows) == 3
    for actual,expected in zip(rows,baseline(events),strict=True):
        assert actual["available_ms"] >= expected["available_ms"]
        assert actual | {"revision":1,"available_ms":expected["available_ms"]} == expected
    j.close()


def test_atomic_rollback(tmp_path):
    j = Journal(tmp_path/"j","a")
    j.append(tape(2))
    with pytest.raises(ValueError):
        j.append([tape(3)[2],(1,0,2,1,False)])
    assert j.position == 2
    assert j.finish() == baseline(tape(2))
    j.close()


def test_future_does_not_change_closed_bars():
    events = tape(171)
    altered = events[:151] + [(ts,i,p*2,q*3,not m) for ts,i,p,q,m in events[151:]]
    def past(rows):
        return [r for r in baseline(rows) if r["available_ms"] < events[151][0]]
    assert len(past(events)) == 180
    assert past(events) == past(altered)



def test_retry_failed_seal():
    import sqlite3
    j = Journal(":memory:","v")
    j.append(tape(1))
    j.db.execute("CREATE TRIGGER fail BEFORE INSERT ON sealed BEGIN SELECT RAISE(ABORT,'disk failure'); END")
    with pytest.raises(sqlite3.IntegrityError):
        j.finish()
    j.db.execute("DROP TRIGGER fail")
    assert j.finish() == baseline(tape(1))
    j.close()
