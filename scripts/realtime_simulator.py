"""Real-time pharmacy simulation with atomic writes."""

import csv
import os
import random
import tempfile
import time

CSV_PATH = "ml/mock_data/demand_signals.csv"
TEMP_DIR = "ml/mock_data"

DRUGS = ["D001", "D002", "D003", "D004", "D005", "D006", "D007", "D008"]
PHARMACIES = ["PH001", "PH002", "PH003"]


def load_data():
    rows = []
    with open(CSV_PATH, newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames
        for row in reader:
            row["current_stock"] = int(row["current_stock"])
            row["daily_qty_sold"] = int(row["daily_qty_sold"])
            rows.append(row)
    return fieldnames, rows


def save_data_atomic(fieldnames, rows):
    os.makedirs(TEMP_DIR, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=TEMP_DIR, suffix=".csv")
    with os.fdopen(fd, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, CSV_PATH)


def run():
    print("Real-time simulator started (3s interval, atomic writes)")
    fieldnames, rows = load_data()
    if not rows:
        print("No data found")
        return

    while True:
        pharmacy = random.choice(PHARMACIES)
        drug = random.choice(DRUGS)

        pharmacy_rows = [r for r in rows if r["pharmacy_id"] == pharmacy and r["drug_id"] == drug]
        if not pharmacy_rows:
            continue

        target = random.choice(pharmacy_rows)
        sold = random.randint(1, 8)

        old_stock = target["current_stock"]
        old_sales = target["daily_qty_sold"]
        target["current_stock"] = max(0, old_stock - sold)
        target["daily_qty_sold"] = old_sales + sold
        target["stock_status"] = "low" if target["current_stock"] < 30 else "ok"

        save_data_atomic(fieldnames, rows)
        print(f"[{time.strftime('%H:%M:%S')}] {pharmacy} {drug}: stock {old_stock}->{target['current_stock']}, sales +{sold}")
        time.sleep(3)


if __name__ == "__main__":
    run()
