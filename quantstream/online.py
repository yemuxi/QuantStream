"""Feed validated aggregate trades to the same streaming engine used by replay."""
import argparse
import asyncio
import hashlib
import json
from decimal import Decimal
from pathlib import Path

from .live import normalize, run_live
from .pipeline import Stream


def fixed(value,scale):
    n = Decimal(str(value))*scale
    if n != int(n):
        raise ValueError("Unexpected market tick size")
    return int(n)


class Online:
    def __init__(self, sink):
        self.stream = Stream()
        self.first = None
        self.sink = sink

    def __call__(self,t):
        if self.first is None:
            self.first = t["source_sequence"]
        seq = t["source_sequence"]-self.first
        if seq != self.stream.frontier+1:
            raise ValueError("Archive sequence is not contiguous")
        rows = self.stream.push((t["ts_ms"],seq,fixed(t["price"],10),
                                 fixed(t["qty"],1000),t["is_buyer_maker"]))
        for row in rows:
            self.sink(row)


def validate(path):
    report = json.loads(path.read_text(encoding="utf8"))
    rows, repaired = [], []
    online = Online(rows.append)
    digest = hashlib.sha256()
    with Path(report["archive"]).open("rb") as f:
        for line in f:
            digest.update(line)
            item = json.loads(line)
            trade = normalize(item["data"],item["receive_time_ns"])
            online(trade)
            if item["source"] == "rest":
                repaired.append(trade["source_sequence"])
            elif item["source"] != "websocket":
                raise ValueError("Unknown transport")
    count = online.stream.frontier+1
    gaps = report["gaps"]
    expected = [i for g in gaps for i in range(g["first"],g["last"]+1)]
    d = report["disconnect"]
    passed = bool(report["passed"] is True and report["status"] == "finished"
        and report["elapsed_seconds"] >= 1800 and d and d["missing"] > 0
        and any(g["first"] == d["before"]+1 and g["last"] == d["after"]-1
                and g["received"] == d["missing"] for g in gaps)
        and all(g["repaired"] and g["received"] == g["last"]-g["first"]+1 for g in gaps)
        and repaired == expected and len(repaired) == report["rest_events"]
        and count == report["events"] == len(repaired)+report["websocket_events"]
        and online.first == report["first_id"] and online.first+count-1 == report["last_id"]
        and any(r["correlation"] is not None for r in rows))
    return dict(passed=passed,archive_sha256=digest.hexdigest(),events=count,
                verified_rest_ids=len(repaired),closed_windows=len(rows),
                report=path.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validate",type=Path)
    parser.add_argument("--proxy")
    parser.add_argument("--duration",type=float,default=1800)
    args = parser.parse_args()
    if args.validate:
        result = validate(args.validate)
        print(result)
        if result["passed"]:
            Path("reports/live_validation.json").write_text(json.dumps(result,indent=2))
        return 0 if result["passed"] else 1
    def emit(row):
        print(json.dumps(row),flush=True)
    report = asyncio.run(run_live(args.duration,args.proxy,Online(emit)))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

