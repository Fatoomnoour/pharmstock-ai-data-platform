import json
import logging
import os

import pandas as pd
from sentence_transformers import SentenceTransformer

logger = logging.getLogger(__name__)

MODEL_NAME = "all-MiniLM-L6-v2"


def load_embedder():

    logger.info(f"Loading: {MODEL_NAME}")

    return SentenceTransformer(MODEL_NAME)


def build_drug_docs():

    docs = []

    json_path = "rag/data/drug_info.json"

    if os.path.exists(json_path):
        with open(json_path, encoding="utf-8") as f:
            drugs = json.load(f)

        for d in drugs:
            text = (
                f"Drug {d['id']} {d['name']}: "
                f"{d['description']} "
                f"Storage: {d['storage']}. "
                f"Supplier: {d['supplier']}"
            )

            docs.append(
                {
                    "id": f"drug_{d['id']}",
                    "text": text,
                    "drug_id": d["id"],
                    "category": d["category"],
                    "type": "drug_info",
                }
            )

    return docs


def build_stock_docs(csv_path="ml/mock_data/demand_signals.csv"):

    if not os.path.exists(csv_path):
        return []

    df = pd.read_csv(csv_path, parse_dates=["signal_date"])

    summary = (
        df.groupby(["pharmacy_id", "drug_id"])
        .agg(
            avg_sales=("daily_qty_sold", "mean"),
            total_sales=("daily_qty_sold", "sum"),
            avg_stock=("current_stock", "mean"),
            last_status=("stock_status", "last"),
            last_velocity=("demand_velocity", "last"),
        )
        .reset_index()
    )

    docs = []

    for _, r in summary.iterrows():
        text = (
            f"Pharmacy {r['pharmacy_id']} "
            f"drug {r['drug_id']}: "
            f"average daily sales "
            f"{r['avg_sales']:.1f} units, "
            f"total sales "
            f"{r['total_sales']:.0f} units, "
            f"average stock "
            f"{r['avg_stock']:.0f} units, "
            f"stock status "
            f"{r['last_status']}, "
            f"demand trend "
            f"{r['last_velocity']}."
        )

        docs.append(
            {
                "id": (f"stock_{r['pharmacy_id']}_{r['drug_id']}"),
                "text": text,
                "pharmacy_id": r["pharmacy_id"],
                "drug_id": r["drug_id"],
                "type": "stock_summary",
            }
        )

    return docs


def build_symptom_docs():
    docs = []
    json_path = "rag/data/symptoms.json"
    if os.path.exists(json_path):
        with open(json_path, encoding="utf-8") as f:
            symptoms = json.load(f)
        for s in symptoms:
            text_ar = s["advice_ar"]
            text_en = s["advice_en"]
            combined = (
                f"Symptom: {s['symptom_ar']} / {s['symptom_en']}. "
                f"Related drugs: {', '.join(s['related_drugs'])}. "
                f"Category: {s['category']}. "
                f"Advice (AR): {text_ar} "
                f"Advice (EN): {text_en}"
            )
            docs.append(
                {
                    "id": f"symptom_{s['symptom_en']}",
                    "text": combined,
                    "symptom_ar": s["symptom_ar"],
                    "symptom_en": s["symptom_en"],
                    "category": s["category"],
                    "requires_rx": str(s["requires_rx"]),
                    "type": "symptom_advice",
                }
            )
    return docs


def build_forecast_docs(csv_path="ml/mock_data/forecasts.csv"):

    if not os.path.exists(csv_path):
        return []

    df = pd.read_csv(csv_path)

    agg = (
        df.groupby(["pharmacy_id", "drug_id"])
        .agg(
            avg_pred=("predicted_qty", "mean"),
            max_pred=("predicted_qty", "max"),
            days=("forecast_date", "count"),
        )
        .reset_index()
    )

    docs = []

    for _, r in agg.iterrows():
        text = (
            f"30-day forecast for pharmacy "
            f"{r['pharmacy_id']} "
            f"drug {r['drug_id']}: "
            f"expected average "
            f"{r['avg_pred']:.1f} units/day, "
            f"peak demand "
            f"{r['max_pred']:.0f} units in a day."
        )

        docs.append(
            {
                "id": (f"fc_{r['pharmacy_id']}_{r['drug_id']}"),
                "text": text,
                "pharmacy_id": r["pharmacy_id"],
                "drug_id": r["drug_id"],
                "type": "forecast",
            }
        )

    return docs


def embed_docs(docs, embedder):

    texts = [d["text"] for d in docs]

    ids = [d["id"] for d in docs]

    metas = [{k: v for k, v in d.items() if k != "text"} for d in docs]

    embs = embedder.encode(texts, show_progress_bar=False).tolist()

    return ids, texts, embs, metas
