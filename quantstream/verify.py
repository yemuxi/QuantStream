"""Reconcile two independent paths, preserving evidence even on mismatch."""
import argparse
import json
import time
from pathlib import Path
import polars as pl
from .pipeline import Stream
from .reference import compare, reference
from .replay import dataset_version, disorder, events, files


def verify(days=7, inject=False):
    paths = files(days)
    source = events(paths)
    stats = {}
    if inject:
        source = disorder(source, stats=stats)
    stream = Stream()
    rows = []
    count = 0
    start = time.perf_counter()
    for count, event in enumerate(source, 1):
        rows.extend(stream.push(event))
        if count % 100000 == 0 and Path('.runtime/STOP').exists():
            raise InterruptedError("quota")
    rows.extend(stream.finish())
    elapsed = time.perf_counter()-start
    actual = pl.DataFrame(rows, infer_schema_length=None)
    report = dict(days=days, dataset=dataset_version(paths), injected=inject,
                  injection=stats, events=count, duplicates=stream.duplicates, invalid=stream.invalid,
                  elapsed=elapsed, windows={})
    for period in (1,5):
        expected = reference(paths, period)
        subset = actual.filter(pl.col('interval_min') == period)
        report['windows'][period] = compare(expected, subset)
    report['passed'] = (all(v['passed'] for v in report['windows'].values())
                        and count-stream.duplicates == stream.frontier+1
                        and stream.invalid == 0 and not stream.pending
                        and (days != 7 or (stream.frontier == 12339518
                             and actual.height == 12096)))
    if inject:
        distinct = stream.frontier+1
        report["passed"] &= (stats["repeated"] == stream.duplicates == distinct//100
                             and 0 < distinct//20-1 <= stats["moved"] <= distinct//20)
    if days == 7:
        first = rows[0]
        report["first"] = {k:first[k] for k in ("event_count","volume","vwap")}
        report["passed"] &= (first["event_count"] == 384 and first["volume"] == 43.616
                             and abs(first["vwap"]-96451.700857) < 1e-6
                             and report["windows"][1]["actual"] == 10080
                             and report["windows"][5]["actual"] == 2016)
    name = f"verify_{days}d" + ("_disorder" if inject else "")
    Path('reports').mkdir(exist_ok=True)
    Path('.runtime').mkdir(exist_ok=True)
    Path(f'reports/{name}.json').write_text(json.dumps(report,indent=2),encoding='utf8')
    if report['passed']:
        actual.write_parquet(f'.runtime/{name}.parquet')
    print(name, count, elapsed, report['passed'])
    return report


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--days',type=int,default=7)
    parser.add_argument('--inject',action='store_true')
    options=parser.parse_args()
    raise SystemExit(0 if verify(options.days, options.inject)['passed'] else 1)
