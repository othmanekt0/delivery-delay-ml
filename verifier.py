"""Vérifie le cube final sans Spark, depuis le CSV et l'export de la démonstration."""
import csv
import json
from collections import defaultdict
from pathlib import Path

def expected_counts(rows):
    counts = defaultdict(lambda: [0, 0, 0])
    cut = "2018-07-01"
    replay = sorted((r for r in rows if r["purchase"] >= cut and r["carrier"] and r["delivered"]
                    and r["purchase"] <= r["carrier"] <= r["delivered"]), key=lambda r:r["purchase"])[:120]
    for r in rows:
        if r["purchase"] >= cut:
            continue
        carrier = r["carrier"] if r["carrier"] < cut else ""
        delivered = r["delivered"] if r["delivered"] < cut else ""
        if r["expected"][:10] < r["purchase"][:10] or (carrier and carrier < r["purchase"]) or (delivered and (not carrier or delivered < carrier)):
            continue
        c = counts[r["region"]]
        c[0] += 1
        c[1] += bool(delivered)
        c[2] += bool(delivered and delivered[:10] > r["expected"][:10])
    for r in replay:
        c = counts[r["region"]]
        c[0] += 1
        c[1] += 1
        c[2] += r["delivered"][:10] > r["expected"][:10]
    return dict(counts)

if __name__ == "__main__":
    root = Path(__file__).parent
    with (root/"data/orders.csv").open(encoding="utf8") as f:
        expected = expected_counts(list(csv.DictReader(f)))
    dashboard = json.loads((root/"resultats/dashboard.json").read_text(encoding="utf-8-sig"))
    got = {r["region"]: [r["orders"], r["completed"], int(r["late"] or 0)] for r in dashboard["regions"]}
    if expected != got:
        raise ValueError({r:(x,got.get(r)) for r,x in expected.items() if x!=got.get(r)})
    totals = [sum(c[i] for c in got.values()) for i in range(3)]
    print(f"Cube vérifié dans {len(got)} régions. Commandes, livraisons classables, retards : {totals}")

