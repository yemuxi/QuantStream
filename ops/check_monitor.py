"""Exercise the local SDK, Prometheus scrape and provisioned Grafana dashboard."""
import json
import os
import time
from pathlib import Path
import sys

import requests
import uvicorn
import threading

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from quantstream.sdk import QuantClient


def check():
    http = requests.Session()
    http.trust_env = False
    for _ in range(100):
        if server.started:
            break
        time.sleep(.1)
    if not server.started:
        raise RuntimeError("API did not start")
    with QuantClient() as client:
        assert client.bars(limit=1)["event_count"][0] == 384
        assert client.factors(limit=10080).height == 10080
    dashboard = http.get("http://127.0.0.1:13000/api/dashboards/uid/quantstream",
        auth=("admin",os.getenv("QS_GRAFANA_PASSWORD","local_demo")),timeout=5)
    dashboard.raise_for_status()
    d = dashboard.json()["dashboard"]
    assert d["title"] == "QuantStream | BTCUSDT replay"
    queries = [t["expr"] for panel in d["panels"] for t in panel["targets"]]
    for _ in range(4):
        time.sleep(5)
        values = {}
        for query in queries:
            result = http.get("http://127.0.0.1:19090/api/v1/query",params={"query":query},timeout=5)
            result.raise_for_status()
            values[query] = [r["value"][1] for r in result.json()["data"]["result"]]
        if all(values.values()) and values[queries[-1]] == ["1"]:
            report = dict(checked_utc=time.time(),dashboard=d["title"],series={k:len(v) for k,v in values.items()},
                          up=values[queries[-1]],sdk_rows=10080)
            Path("reports/monitor.json").write_text(json.dumps(report,indent=2))
            print(report)
            return
    raise RuntimeError(values)


if __name__ == "__main__":
    server = uvicorn.Server(uvicorn.Config("quantstream.api:app",host="127.0.0.1",port=8000))
    thread = threading.Thread(target=server.run,daemon=True)
    thread.start()
    try:
        check()
    finally:
        server.should_exit = True
        thread.join(5)

