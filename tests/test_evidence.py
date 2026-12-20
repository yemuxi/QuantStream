"""Cross-check committed acceptance reports without network or raw market data."""
import json
import statistics
from pathlib import Path

from quantstream.factors import FACTOR_NAMES
from quantstream.reference import SCALES


def report(name):
    return json.loads((Path("reports")/(name+".json")).read_text(encoding="utf-8-sig"))


def aligned(checks, minutes):
    for period in (1,5):
        window = checks[str(period)]
        assert window["passed"] and window["actual"] == window["expected"] == minutes//period
        columns = window["columns"]
        assert set(FACTOR_NAMES).issubset(columns) and len(FACTOR_NAMES) == 20
        assert all(c["mismatches"] == c["null_mismatches"] == 0 for c in columns.values())
        assert all(columns[k]["max_abs"] == 0 for k in SCALES)


def test_replay_reports():
    a,b = report("verify_7d"),report("verify_7d_disorder")
    assert a["passed"] and b["passed"] and a["dataset"] == b["dataset"]
    assert a["events"] == b["events"]-b["duplicates"] == 12339519
    assert b["injection"]["moved"] == 616974
    assert b["duplicates"] == b["injection"]["repeated"] == 123395
    assert a["first"] == b["first"]
    assert a["first"]["event_count"] == 384 and a["first"]["volume"] == 43.616
    assert abs(a["first"]["vwap"]-96451.700857) < 1e-6
    for r in (a,b):
        aligned(r["windows"],10080)


def test_outage_report():
    r = report("outage")
    assert r["passed"] and r["published"] == r["committed"] == 731065
    aligned(r["checks"],1440)
    f = r["faults"]
    phases = [f[k] for k in ("consumer_interruption","after_write_before_ack","finish")]
    assert [p["exit_code"] for p in phases] == [81,82,0]
    assert [p["start"] for p in phases] == [0,25000,50000]
    assert len({p["pid"] for p in phases}) == 3
    assert f["clickhouse_service_stop_failures_observed"] == 1
    assert f["redis_rebuilt_keys"] == 2
    for k,n in (("trades",731065),("bars",1728)):
        c = r["counts"][k]
        assert c["logical"] == c["run_logical"] == n
        assert c["run_physical"] == n + phases[1][k]


def test_live_reports():
    validation = report("live_validation")
    r = report(Path(validation["report"]).stem)
    assert validation["passed"] and r["passed"] and r["elapsed_seconds"] >= 1800
    assert r["events"] == validation["events"] == r["last_id"]-r["first_id"]+1
    assert validation["verified_rest_ids"] == r["rest_events"] > 0
    assert r["websocket_events"] + r["rest_events"] == r["events"]
    assert all(g["repaired"] and g["last"]-g["first"]+1 == g["received"] for g in r["gaps"])


def test_benchmark_report():
    data = report("metrics")
    runs = data["runs"]
    assert len(runs) == len(set(r["pid"] for r in runs)) == 5
    assert len(set(r["output_sha256"] for r in runs)) == 1
    assert all(r["recovery"]["output_and_state_match"] for r in runs)
    for key in ("throughput_eps","stable_throughput_eps"):
        assert statistics.median(r[key] for r in runs) == data["median"][key]
    assert data["max_peak_rss_bytes"] == max(r["peak_rss_bytes"] for r in runs)



def test_extra_evidence():
    timing = report("availability")
    assert timing == dict(rows=12096,changed=492,maximum_ms=987,before_close=0,earlier_than_ordered=0)
    r = report("metrics")
    for key in ("p50","p95","p99","p99.9"):
        assert statistics.median(x["push_latency_us"][key] for x in r["runs"]) == r["median"]["push_latency_us"][key]
    assert statistics.median(x["recovery"]["recovery_ms"] for x in r["runs"]) == r["median"]["recovery_ms"]
    m = report("monitor")
    assert m["up"] == ["1"] and len(m["series"]) == 10 and min(m["series"].values()) > 0
    validation = report("live_validation")
    live = report(Path(validation["report"]).stem)
    d = live["disconnect"]
    assert d["after"]-d["before"]-1 == d["missing"] > 0
    assert any(g["first"] == d["before"]+1 and g["last"] == d["after"]-1 for g in live["gaps"])
    assert sum(g["received"] for g in live["gaps"]) == live["rest_events"]


def test_local_archive_if_available():
    import pytest
    from quantstream.online import validate
    validation = report("live_validation")
    path = Path("reports")/validation["report"]
    if not Path(report(path.stem)["archive"]).is_file():
        pytest.skip("Capture archive is local only")
    assert validate(path) == validation
