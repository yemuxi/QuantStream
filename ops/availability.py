"""Quantify changes in availability under injected disorder."""
import json
from pathlib import Path
import polars as pl


def compare_times():
    a,b = (pl.read_parquet(f".runtime/verify_7d{s}.parquet") for s in ("","_disorder"))
    keys = ["symbol","ts_ms","interval_min"]
    both = a.join(b,on=keys,validate="1:1")
    if both.height != a.height or a.height != b.height:
        raise ValueError("Unpaired windows")
    close = both["ts_ms"]+both["interval_min"]*60000
    x,y = both["available_ms"],both["available_ms_right"]
    return dict(rows=both.height,changed=int((x!=y).sum()),maximum_ms=int((x-y).abs().max()),
                before_close=int(((x<close)|(y<close)).sum()),earlier_than_ordered=int((y<x).sum()))


if __name__=="__main__":
    result = compare_times()
    print(result)
    Path("reports/availability.json").write_text(json.dumps(result,indent=2))

