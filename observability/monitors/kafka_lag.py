import logging
import subprocess
from datetime import datetime
from typing import Dict, List, Optional

from observability.config.settings import (
    KAFKA_LAG_ERROR_MESSAGES,
    KAFKA_LAG_WARN_MESSAGES,
)

logger = logging.getLogger(__name__)

TOPICS = [
    "stock.sale.transaction",
    "stock.inventory.updated",
    "stock.expiry.alert",
    "stock.return.processed",
]


def run_kafka_consumer_group_cmd(
    group: str, bootstrap: str = "localhost:9092"
) -> Optional[str]:
    try:
        result = subprocess.run(
            [
                "kafka-consumer-groups",
                "--bootstrap-server", bootstrap,
                "--group", group,
                "--describe",
            ],
            capture_output=True, text=True, timeout=30,
        )
        return result.stdout
    except (subprocess.TimeoutExpired, FileNotFoundError) as e:
        logger.warning(f"kafka-consumer-groups not available: {e}")
        return None


def parse_lag_output(output: str) -> List[Dict]:
    lines = output.strip().split("\n")
    if len(lines) < 2:
        return []
    results = []
    for line in lines[1:]:
        parts = line.split()
        if len(parts) >= 6:
            results.append({
                "topic": parts[0],
                "partition": parts[1],
                "current_offset": parts[2],
                "log_end_offset": parts[3],
                "lag": int(parts[4]),
                "consumer_id": parts[5],
            })
    return results


def check_consumer_lag(bootstrap: str = "localhost:9092") -> Dict:
    output = run_kafka_consumer_group_cmd("pharmacy-streaming", bootstrap)
    if output is None:
        return {"status": "error", "detail": "kafka-consumer-groups not available"}

    parsed = parse_lag_output(output)
    if not parsed:
        return {"status": "warn", "detail": "no consumer group found or empty"}

    total_lag = sum(p["lag"] for p in parsed)
    max_lag = max(p["lag"] for p in parsed) if parsed else 0
    status = "ok"
    if total_lag > KAFKA_LAG_ERROR_MESSAGES:
        status = "error"
    elif total_lag > KAFKA_LAG_WARN_MESSAGES:
        status = "warn"

    return {
        "timestamp": str(datetime.utcnow()),
        "bootstrap": bootstrap,
        "total_lag": total_lag,
        "max_lag": max_lag,
        "partitions": len(parsed),
        "status": status,
        "topics": list(set(p["topic"] for p in parsed)),
        "partitions_detail": parsed,
    }


def check_topic_exists(topic: str, bootstrap: str = "localhost:9092") -> Dict:
    try:
        result = subprocess.run(
            [
                "kafka-topics", "--bootstrap-server", bootstrap,
                "--describe", "--topic", topic,
            ],
            capture_output=True, text=True, timeout=30,
        )
        exists = result.returncode == 0
        return {"topic": topic, "exists": exists, "status": "ok" if exists else "error"}
    except (subprocess.TimeoutExpired, FileNotFoundError):
        return {
            "topic": topic, "exists": False,
            "status": "warn", "detail": "kafka-topics not available",
        }


def run_all_kafka_checks(bootstrap: str = "localhost:9092") -> Dict:
    lag = check_consumer_lag(bootstrap)
    topic_checks = [check_topic_exists(t, bootstrap) for t in TOPICS]
    missing_topics = [t["topic"] for t in topic_checks if not t["exists"]]
    return {
        "timestamp": str(datetime.utcnow()),
        "consumer_lag": lag,
        "topics": topic_checks,
        "missing_topics": missing_topics,
        "overall_status": (
            "error" if missing_topics or lag.get("status") == "error"
            else "ok"
        ),
    }
