import logging
from datetime import datetime
from typing import Optional

import requests

from observability.config.settings import SLACK_WEBHOOK_URL

logger = logging.getLogger(__name__)


def send_slack_alert(
    title: str,
    message: str,
    level: str = "warning",
    webhook_url: Optional[str] = None,
) -> bool:
    url = webhook_url or SLACK_WEBHOOK_URL
    if not url:
        logger.warning("No SLACK_WEBHOOK_URL configured, skipping alert")
        return False

    colors = {
        "info": "#36a64f", "warning": "#ffcc00",
        "error": "#ff0000", "critical": "#cc0000",
    }
    color = colors.get(level, "#36a64f")

    payload = {
        "attachments": [
            {
                "fallback": f"[{level.upper()}] {title}",
                "color": color,
                "title": title,
                "text": message,
                "footer": "Pharmacy Stock Observability",
                "ts": int(datetime.utcnow().timestamp()),
            }
        ]
    }

    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        logger.info(f"Slack alert sent: {title}")
        return True
    except requests.RequestException as e:
        logger.error(f"Failed to send Slack alert: {e}")
        return False


def send_observability_report(summary: dict, webhook_url: Optional[str] = None) -> bool:
    url = webhook_url or SLACK_WEBHOOK_URL
    if not url:
        return False

    status = summary.get("overall_status", "unknown")
    emoji = {"ok": "✅", "warn": "⚠️", "error": "❌"}.get(status, "❓")
    lines = [
        f"{emoji} *Observability Report*",
        f"*Status:* {status}",
        f"*Time:* {summary.get('timestamp', 'N/A')}",
    ]

    for key, val in summary.items():
        if key in ("timestamp", "overall_status"):
            continue
        if isinstance(val, list):
            errors = [
                v for v in val
                if isinstance(v, dict) and v.get("status") == "error"
            ]
            warns = [
                v for v in val
                if isinstance(v, dict) and v.get("status") == "warn"
            ]
            if errors:
                lines.append(f"  • {key}: {len(errors)} errors")
            if warns:
                lines.append(f"  • {key}: {len(warns)} warnings")
        elif isinstance(val, dict) and val.get("status") in ("error", "warn"):
            lines.append(f"  • {key}: {val['status']} - {val.get('detail', '')}")

    return send_slack_alert(
        title="Observability Report",
        message="\n".join(lines),
        level=(
            "error" if status == "error"
            else "warning" if status == "warn"
            else "info"
        ),
    )
