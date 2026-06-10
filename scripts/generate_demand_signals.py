"""
يولّد demand_signals.csv من الـ simulator عشان الداش بورد يتحدث.
شغّل: python scripts/generate_demand_signals.py
"""
import os
import sys
import random
from datetime import datetime, timedelta

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ingestion.simulator import PharmacySimulator

DATA_PATH = "ml/mock_data/demand_signals.csv"
PHARMACIES = ["PH001", "PH002", "PH003"]
NUM_DRUGS = 8
DAYS = 365


def generate_signals():
    rows = []
    base_date = datetime.now() - timedelta(days=DAYS)

    for pharm_id in PHARMACIES:
        sim = PharmacySimulator(pharmacy_id=pharm_id)

        for day_offset in range(DAYS):
            date = base_date + timedelta(days=day_offset)
            season = _get_season(date)

            for drug in sim.DRUGS:
                daily_sold = max(0, int(random.gauss(15, 5)))

                stock_item = sim.inventory[drug.drug_id]
                stock_item.quantity = max(0, stock_item.quantity - daily_sold)

                current_stock = stock_item.quantity

                if current_stock <= drug.reorder_level:
                    stock_item.quantity += random.randint(30, 100)

                if random.random() < 0.2:  # 20% chance of low stock
                    current_stock = max(0, min(25, current_stock - random.randint(5, 15)))

                demand_velocity = _get_velocity(daily_sold, date)
                urgency = max(0, min(100, drug.reorder_level - current_stock + 10))

                rows.append({
                    "signal_date": date.strftime("%Y-%m-%d"),
                    "day_of_week": date.weekday(),
                    "pharmacy_id": pharm_id,
                    "drug_id": drug.drug_id,
                    "daily_qty_sold": daily_sold,
                    "current_stock": current_stock,
                    "stock_status": "low" if current_stock < 30 else "ok",
                    "demand_velocity": demand_velocity,
                    "reorder_urgency_score": urgency,
                    "season": season,
                    "category": drug.category,
                    "rolling_7d_avg": round(random.uniform(10, 20), 1),
                    "rolling_30d_avg": round(random.uniform(12, 18), 1),
                    "unit_price": drug.unit_price,
                })

    return pd.DataFrame(rows)


def _get_season(date):
    m = date.month
    if 3 <= m <= 5:
        return "spring"
    if 6 <= m <= 8:
        return "summer"
    if 9 <= m <= 11:
        return "autumn"
    return "winter"


def _get_velocity(sold, date):
    if sold > 20:
        return "high"
    if sold > 10:
        return "medium"
    return "low"


if __name__ == "__main__":
    os.makedirs(os.path.dirname(DATA_PATH), exist_ok=True)
    df = generate_signals()
    df.to_csv(DATA_PATH, index=False)
    print(f"Generated {len(df)} rows -> {DATA_PATH}")
