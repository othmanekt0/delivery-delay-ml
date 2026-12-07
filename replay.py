import csv
import json
import time
import uuid
from pathlib import Path

def replay(limit=120):
    cutoff="2018-07-01"
    with open("data/orders.csv",encoding="utf8") as f:
        orders=sorted((r for r in csv.DictReader(f) if r["purchase"]>=cutoff and r["delivered"] and r["carrier"] and
            r["purchase"]<=r["carrier"]<=r["delivered"]),key=lambda r:r["purchase"])[:limit]
    events=[]
    for r in orders:
        for kind in ("purchase","carrier","delivered"):
            events.append(dict(id=r["id"],region=r["region"],purchase=r["purchase"],expected=r["expected"],kind=kind,ts=r[kind]))
    path = Path("/state/scenario.ndjson")
    with path.open("w", encoding="utf8") as f:
        for event in sorted(events, key=lambda e: e["ts"]):
            f.write(json.dumps(event)+"\n")

def emit(marker):
    with Path("/state/scenario.ndjson").open(encoding="utf8") as source, open("/feed/events.ndjson","a",encoding="utf8") as feed:
        for line in source:
            feed.write(line)
            feed.flush()
            time.sleep(0.16)
        feed.write(json.dumps({"marker":marker})+"\n")

if __name__=="__main__":
    replay()
