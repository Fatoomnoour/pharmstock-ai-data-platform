import logging
import os

os.environ["CHROMA_TELEMETRY"] = "false"
os.environ["CHROMA_NO_TELEMETRY"] = "true"

logging.getLogger("transformers").setLevel(logging.CRITICAL)
logging.getLogger("sentence_transformers").setLevel(logging.CRITICAL)

import sentence_transformers.base.modality as _st_modality
original_is_image = _st_modality.is_image_url_or_path
_st_modality.is_image_url_or_path = lambda text: False
original_infer = _st_modality.infer_modality

def patched_infer_modality(sample, supported_modalities=None):
    if isinstance(sample, str):
        return "text"
    return original_infer(sample, supported_modalities)

_st_modality.infer_modality = patched_infer_modality

import chromadb

logger = logging.getLogger(__name__)

CHROMA_PATH = "ml/chroma_db"

COL_DRUGS = "pharmacy_drugs"
COL_STOCK = "pharmacy_stock"
COL_FORECAST = "pharmacy_forecasts"
COL_SYMPTOMS = "pharmacy_symptoms"


def get_client():

    os.makedirs(CHROMA_PATH, exist_ok=True)

    return chromadb.PersistentClient(path=CHROMA_PATH)


def get_col(client, name):

    return client.get_or_create_collection(name=name, metadata={"hnsw:space": "cosine"})


def upsert(col, ids, texts, embs, metas):

    for i in range(0, len(ids), 100):
        col.upsert(
            ids=ids[i : i + 100],
            documents=texts[i : i + 100],
            embeddings=embs[i : i + 100],
            metadatas=metas[i : i + 100],
        )

    logger.info(f"Upserted {len(ids)} docs into {col.name}")


def search(col, query_emb, n=4):

    res = col.query(
        query_embeddings=[query_emb],
        n_results=n,
        include=["documents", "metadatas", "distances"],
    )

    hits = []

    for doc, meta, dist in zip(
        res["documents"][0], res["metadatas"][0], res["distances"][0]
    ):
        hits.append({"text": doc, "meta": meta, "score": round(1 - dist, 3)})

    return hits


def build_index():

    from rag.embeddings import (
        build_drug_docs,
        build_forecast_docs,
        build_stock_docs,
        build_symptom_docs,
        embed_docs,
        load_embedder,
    )

    embedder = load_embedder()

    client = get_client()

    sources = [
        (build_drug_docs(), COL_DRUGS),
        (build_stock_docs(), COL_STOCK),
        (build_forecast_docs(), COL_FORECAST),
        (build_symptom_docs(), COL_SYMPTOMS),
    ]

    for docs, col_name in sources:
        if docs:
            ids, texts, embs, metas = embed_docs(docs, embedder)

            col = get_col(client, col_name)

            upsert(col, ids, texts, embs, metas)

    print("Index built OK")

    return client
