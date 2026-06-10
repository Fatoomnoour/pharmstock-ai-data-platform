# streaming/alert_engine.py
# بيبعت alerts على Slack + يكتب في logs

import json
import logging
import os
from datetime import datetime

import requests
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

SLACK_WEBHOOK = os.getenv("SLACK_WEBHOOK_URL", "")

LEVEL_EMOJI = {
    "info":     ":information_source:",
    "warning":  ":warning:",
    "critical": ":rotating_light:",
}
LEVEL_COLOR = {
    "info":     "#36a64f",
    "warning":  "#ffcc00",
    "critical": "#ff0000",
}


def send_alert(level: str, title: str, message: str, extra: dict = None):
    """
    يبعت alert على Slack بـ attachment format.
    لو SLACK_WEBHOOK مش موجود — يكتفي بالـ log.
    level: info | warning | critical
    """
    emoji   = LEVEL_EMOJI.get(level, ":bell:")
    color   = LEVEL_COLOR.get(level, "#cccccc")
    ts_str  = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    log_msg = f"[{level.upper()}] {title} — {message}"
    if level == "critical":
        logger.error(log_msg)
    elif level == "warning":
        logger.warning(log_msg)
    else:
        logger.info(log_msg)

    if not SLACK_WEBHOOK:
        return   # Slack غير مهيأ — نكتفي بالـ log

    payload = {
        "attachments": [{
            "color": color,
            "title": f"{emoji} {title}",
            "text":  message,
            "footer": f"Pharmacy Monitor | {ts_str}",
            "fields": [
                {"title": k, "value": str(v), "short": True}
                for k, v in (extra or {}).items()
            ],
        }]
    }
    try:
        resp = requests.post(
            SLACK_WEBHOOK,
            data=json.dumps(payload),
            headers={"Content-Type": "application/json"},
            timeout=5,
        )
        resp.raise_for_status()
    except Exception as e:
        logger.error(f"Slack alert failed: {e}")