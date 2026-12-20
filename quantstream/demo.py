"""Replay an hour with a late trade, a restart and one duplicate."""
import json
from itertools import takewhile
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from .recovery import Journal
from .reference import compare, reference
from .replay import events, files


def demo():
    paths = files(1)
    source = events(paths)
    first = next(source)
    end = first[0] - first[0] % 60000 + 3600000
    tape = [first, *takewhile(lambda t:t[0] < end,source)]
    # Delay the last trade of a millisecond so equal-time ordering stays stable.
    i = next(i for i in range(len(tape)-1) if tape[i][0] < tape[i+1][0])
    delayed = tape.pop(i)
    tape.insert(len(tape)//2,delayed)
    arrivals = [(t,j,p,q,m) for j,(t,_,p,q,m) in enumerate(tape)]
    with TemporaryDirectory() as folder:
        db = Path(folder)/"demo.db"
        j = Journal(db,"demo")
        split = len(arrivals)//3
        j.append(arrivals[:split])
        j.close()
        j = Journal(db,"demo")
        print("Restart at",j.position,"resending one duplicate and one delayed trade")
        j.append(arrivals[split-1:])
        rows = j.finish()
        versions = j.db.execute("SELECT revision,count(*) FROM bars GROUP BY revision").fetchall()
        j.close()
    actual = pl.DataFrame(rows,infer_schema_length=None)
    print("Stored rows by revision",versions)
    passed = len(versions) == 2
    for period in (1,5):
        expected = reference(paths,period).filter(pl.col("ts_ms") < end)
        result = compare(expected,actual.filter(pl.col("interval_min")==period))
        print(period,"min",result["actual"],"windows","PASS" if result["passed"] else "FAIL")
        passed &= result["passed"]
    print(json.dumps(rows[0],indent=2))
    return passed


if __name__ == "__main__":
    raise SystemExit(0 if demo() else 1)

