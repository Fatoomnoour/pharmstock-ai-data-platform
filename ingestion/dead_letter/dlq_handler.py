# ingestion/dead_letter/dlq_handler.py
# Dead Letter Queue — يحفظ كل event فشل validation أو Kafka publish

import json
import logging
from datetime import datetime
from pathlib import Path

logger = logging.getLogger(__name__)

DLQ_PATH = Path("ingestion/dead_letter/dlq_events.jsonl")


class DLQHandler:
    """
    بيحفظ الـ failed events في JSONL file.
    كل سطر = event واحد فاشل مع metadata كاملة.
    """

    def __init__(self, dlq_path: Path = DLQ_PATH):
        self.dlq_path = dlq_path
        self.dlq_path.parent.mkdir(parents=True, exist_ok=True)

    def send_to_dlq(self, event: dict, reason: str, source: str = "unknown"):
        """
        يكتب event فاشل في الـ DLQ مع:
        - reason: سبب الفشل
        - source: ingestion | streaming | kafka
        - failed_at: وقت الفشل
        """
        record = {
            "failed_at": datetime.utcnow().isoformat(),
            "source":    source,
            "reason":    reason,
            "original_event": event,
        }
        try:
            with open(self.dlq_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, default=str) + "\n")
            logger.warning(f"[DLQ] Event sent to dead letter queue. Reason: {reason}")
        except Exception as e:
            logger.error(f"[DLQ] Failed to write to DLQ: {e}")

    def replay_dlq(self, callback) -> dict:
        """
        يعيد معالجة الـ events الفاشلة.
        callback = الدالة اللي هتعالج كل event (مثلاً kafka_producer.send)
        Returns: {"replayed": N, "still_failed": M}
        """
        if not self.dlq_path.exists():
            return {"replayed": 0, "still_failed": 0}

        replayed, still_failed = 0, 0
        remaining = []

        with open(self.dlq_path, "r") as f:
            for line in f:
                record = json.loads(line.strip())
                try:
                    callback(record["original_event"])
                    replayed += 1
                except Exception:
                    remaining.append(line)
                    still_failed += 1

        with open(self.dlq_path, "w") as f:
            f.writelines(remaining)

        logger.info(f"[DLQ] Replayed {replayed}, still failed: {still_failed}")
        return {"replayed": replayed, "still_failed": still_failed}

    def count(self) -> int:
        """كام event في الـ DLQ دلوقتي"""
        if not self.dlq_path.exists():
            return 0
        with open(self.dlq_path) as f:
            return sum(1 for _ in f)