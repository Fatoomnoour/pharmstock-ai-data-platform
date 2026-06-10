from unittest.mock import MagicMock, patch

from observability.config.settings import (
    CRITICAL_EXPIRY_DAYS,
    DAG_SUCCESS_THRESHOLD,
    LOW_STOCK_THRESHOLD,
)


class TestSettings:
    def test_low_stock_threshold_is_int(self):
        assert isinstance(LOW_STOCK_THRESHOLD, int)
        assert LOW_STOCK_THRESHOLD > 0

    def test_critical_expiry_days_is_int(self):
        assert isinstance(CRITICAL_EXPIRY_DAYS, int)
        assert CRITICAL_EXPIRY_DAYS > 0

    def test_dag_success_threshold_is_float(self):
        assert isinstance(DAG_SUCCESS_THRESHOLD, float)
        assert 0 < DAG_SUCCESS_THRESHOLD <= 1.0


class TestSystemMetrics:
    def test_check_disk_usage_returns_dict(self):
        from observability.monitors.system_metrics import check_disk_usage
        result = check_disk_usage()
        assert isinstance(result, dict)
        assert "total_gb" in result
        assert "free_gb" in result
        assert "status" in result

    def test_check_file_sizes(self):
        from observability.monitors.system_metrics import check_file_sizes
        result = check_file_sizes(["observability"])
        assert isinstance(result, list)
        assert len(result) > 0
        assert result[0]["status"] == "ok"

    def test_check_checkpoints_missing(self):
        from observability.monitors.system_metrics import check_checkpoints
        result = check_checkpoints("/nonexistent/path")
        assert result["exists"] is False


class TestSlackAlerting:
    @patch("observability.alerting.slack.requests.post")
    def test_send_slack_alert_success(self, mock_post):
        from observability.alerting.slack import send_slack_alert
        mock_post.return_value = MagicMock(ok=True)
        mock_post.return_value.raise_for_status.return_value = None

        result = send_slack_alert(
            title="Test Alert",
            message="This is a test",
            level="warning",
            webhook_url="https://hooks.slack.com/test",
        )
        assert result is True

    @patch("observability.alerting.slack.requests.post")
    def test_send_slack_alert_failure(self, mock_post):
        from requests.exceptions import HTTPError

        from observability.alerting.slack import send_slack_alert
        mock_post.return_value.raise_for_status.side_effect = HTTPError("500")

        result = send_slack_alert(
            title="Test Alert",
            message="This is a test",
            webhook_url="https://hooks.slack.com/test",
        )
        assert result is False

    def test_no_webhook_returns_false(self):
        from observability.alerting.slack import send_slack_alert
        result = send_slack_alert("Test", "No webhook", webhook_url="")
        assert result is False


class TestEscalation:
    def test_escalation_levels(self):
        from observability.alerting.escalation import EscalationLevel, EscalationPolicy
        policy = EscalationPolicy("test", max_failures_before_escalate=2)

        assert policy.record_failure("check1") == EscalationLevel.SILENT
        assert policy.record_failure("check1") == EscalationLevel.SLACK
        assert policy.record_failure("check1") == EscalationLevel.SLACK

    def test_success_resets_failures(self):
        from observability.alerting.escalation import EscalationLevel, EscalationPolicy
        policy = EscalationPolicy("test", max_failures_before_escalate=2)

        policy.record_failure("check1")
        policy.record_failure("check1")
        policy.record_success("check1")
        assert policy.record_failure("check1") == EscalationLevel.SILENT


class TestStructuredLogger:
    def test_json_formatter(self):
        import logging

        from observability.logging.structured_logger import JSONFormatter

        formatter = JSONFormatter()
        record = logging.LogRecord(
            name="test", level=logging.INFO,
            pathname="", lineno=0, msg="hello",
            args=(), exc_info=None,
        )
        output = formatter.format(record)
        assert '"message": "hello"' in output
        assert '"level": "INFO"' in output
        assert '"timestamp"' in output
