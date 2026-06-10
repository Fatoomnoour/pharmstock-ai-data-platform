import logging

from sentence_transformers import SentenceTransformer

from rag.vector_store import (
    COL_DRUGS,
    COL_FORECAST,
    COL_STOCK,
    COL_SYMPTOMS,
    get_client,
    get_col,
    search,
)

logger = logging.getLogger(__name__)

INTENT_COL_MAP = {
    "stock_alert": COL_STOCK,
    "forecast": COL_FORECAST,
    "sales": COL_STOCK,
    "drug_info": COL_DRUGS,
    "symptom_advice": COL_SYMPTOMS,
}


class Retriever:
    def __init__(self):

        self.embedder = SentenceTransformer("all-MiniLM-L6-v2")

        client = get_client()

        self.cols = [
            get_col(client, COL_DRUGS),
            get_col(client, COL_STOCK),
            get_col(client, COL_FORECAST),
            get_col(client, COL_SYMPTOMS),
        ]

        logger.info("Retriever ready")

    def retrieve(self, query, n=3, intent=None):

        emb = self.embedder.encode(query).tolist()

        priority_col = INTENT_COL_MAP.get(intent)

        hits = []

        for col in self.cols:
            try:
                results = search(col, emb, n=n * 2)
                for h in results:
                    if priority_col and col.name == priority_col:
                        h["score"] *= 1.5
                hits.extend(results)

            except Exception:
                pass

        hits.sort(key=lambda x: x["score"], reverse=True)

        top = hits[:n]

        ctx = "\n".join(f"[{i + 1}] {h['text']}" for i, h in enumerate(top))

        return ctx if ctx else "No relevant data found."
