"""Prepare minimal regional order data. Usage: python prepare.py archive.zip"""
from pathlib import Path
import csv
import io
import sys
import zipfile

def rows(archive, name):
    with archive.open(f"olist_{name}_dataset.csv") as source:
        yield from csv.DictReader(io.TextIOWrapper(source, encoding="utf-8-sig"))

def prepare(path):
    folder = Path(__file__).parent / "data"
    folder.mkdir(exist_ok=True)
    fields = ["id", "region", "purchase", "carrier", "expected", "delivered"]
    with zipfile.ZipFile(path) as archive:
        regions = {r["customer_id"]: r["customer_state"] for r in rows(archive, "customers")}
        with (folder / "orders.csv").open("w", encoding="utf8", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=fields)
            writer.writeheader()
            for r in rows(archive, "orders"):
                writer.writerow(dict(zip(fields, [r["order_id"], regions.get(r["customer_id"], "NA"),
                    r["order_purchase_timestamp"], r["order_delivered_carrier_date"],
                    r["order_estimated_delivery_date"], r["order_delivered_customer_date"]])))
if __name__ == "__main__":
    prepare(sys.argv[1])

