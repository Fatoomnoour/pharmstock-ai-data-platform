"""
يحاكي الـ real-time data update للداش بورد.
يشيل في الخلفية ويحدث demand_signals.csv كل 5 ثواني.
شغّل: python scripts/update_realtime.py
"""
import os
import random
import time
from datetime import datetime

import pandas as pd

DATA_PATH = "ml/mock_data/demand_signals.csv"

LOW_STOCK_THRESHOLD = 30
URGENT_REORDER_THRESHOLD = 60


def apply_updates(df):
    df = df.copy()
    df["signal_date"] = pd.to_datetime(df["signal_date"])
    today = datetime.now().strftime("%Y-%m-%d")

    for idx in df.sample(n=max(1, len(df) // 10)).index:  # update ~10%
        current_stock = df.at[idx, "current_stock"]
        sold_today = random.randint(0, 5)
        df.at[idx, "daily_qty_sold"] = max(
            0, int(df.at[idx, "daily_qty_sold"]) + random.randint(-2, 3)
        )
        new_stock = max(0, current_stock - sold_today)
        df.at[idx, "current_stock"] = max(0, new_stock)

        if new_stock < LOW_STOCK_THRESHOLD:
            df.at[idx, "stock_status"] = "low"
            df.at[idx, "reorder_urgency_score"] = min(
                100, df.at[idx, "reorder_urgency_score"] + random.randint(5, 15)
            )
        else:
            if new_stock > LOW_STOCK_THRESHOLD * 2 and df.at[idx, "reorder_urgency_score"] > 0:
                df.at[idx, "reorder_urgency_score"] = max(
                    0, df.at[idx, "reorder_urgency_score"] - random.randint(1, 5)
                )
            df.at[idx, "stock_status"] = "ok"

        df.at[idx, "rolling_7d_avg"] = round(
            df.at[idx, "rolling_7d_avg"] + random.uniform(-1, 1), 1
        )

    today_mask = df["signal_date"] == today
    today_rows = df[today_mask]

    if not today_rows.empty:
        avg_sold = today_rows["daily_qty_sold"].mean()
        avg_stock = today_rows["current_stock"].mean()
        low_count = (today_rows["current_stock"] < LOW_STOCK_THRESHOLD).sum()
        print(
            f"[{datetime.now().strftime('%H:%M:%S')}] "
            f"Today: avg_sold={avg_sold:.0f}, "
            f"avg_stock={avg_stock:.0f}, "
            f"low_stock={low_count}, "
            f"updated={len(df) // 10}"
        )

    return df


if __name__ == "__main__":
    print("Real-time updater started (every 5s)...")
    while True:
        try:
            if os.path.exists(DATA_PATH):
                df = pd.read_csv(DATA_PATH)
                df = apply_updates(df)
                df.to_csv(DATA_PATH, index=False)
            time.sleep(5)
        except KeyboardInterrupt:
            print("Stopped.")
            break
        except Exception as e:
            print(f"Error: {e}")
            time.sleep(5)
