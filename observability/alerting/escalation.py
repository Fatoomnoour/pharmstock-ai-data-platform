import logging
from enum import Enum

logger = logging.getLogger(__name__)


class EscalationLevel(Enum):
    SILENT = 0
    SLACK = 1
    EMAIL = 2
    PAGER = 3


class EscalationPolicy:
    def __init__(
        self,
        name: str,
        max_failures_before_escalate: int = 3,
        cooldown_minutes: int = 30,
    ):
        self.name = name
        self.max_failures = max_failures_before_escalate
        self.cooldown = cooldown_minutes
        self._consecutive_failures: dict = {}

    def record_failure(self, check_name: str) -> EscalationLevel:
        count = self._consecutive_failures.get(check_name, 0) + 1
        self._consecutive_failures[check_name] = count
        if count >= self.max_failures * 3:
            return EscalationLevel.PAGER
        if count >= self.max_failures * 2:
            return EscalationLevel.EMAIL
        if count >= self.max_failures:
            return EscalationLevel.SLACK
        return EscalationLevel.SILENT

    def record_success(self, check_name: str):
        self._consecutive_failures.pop(check_name, None)

    def should_alert(self, check_name: str) -> bool:
        return self._consecutive_failures.get(check_name, 0) >= self.max_failures
