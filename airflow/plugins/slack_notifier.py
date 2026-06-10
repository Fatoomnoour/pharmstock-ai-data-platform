import logging
import os

import requests

logger = logging.getLogger(__name__)


def send_slack(message, channel="#pharmacy-alerts"):

    webhook = os.getenv("SLACK_WEBHOOK_URL", "")

    if not webhook:
        logger.info(f"[SLACK-MOCK] {message}")
        return

    try:
        requests.post(
            webhook,
            json={"channel": channel, "text": message},
            timeout=5
        )

        logger.info("Slack notification sent")

    except Exception as e:
        logger.error(f"Slack error: {e}")


def notify_success(dag_id, execution_date):

    send_slack(
        f":white_check_mark: DAG *{dag_id}* completed OK | {execution_date}"
    )


def notify_failure(context):

    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id

    send_slack(
        f":x: FAILED: *{dag_id}* / {task_id}",
        channel="#pharmacy-alerts"
    )
