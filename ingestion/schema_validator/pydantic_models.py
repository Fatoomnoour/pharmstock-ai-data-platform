# ingestion/schema_validator/pydantic_models.py
# يتحقق من الـ event قبل الإرسال — بيرجع (valid, error_msg)

import logging
from typing import Optional, Tuple

from pydantic import ValidationError

from ingestion.schemas import parse_event

logger = logging.getLogger(__name__)


def validate_event(raw: dict) -> Tuple[bool, Optional[str]]:
    """
    يأخد dict خام ويتحقق منه.
    Returns: (True, None) لو صح
             (False, error_message) لو فيه مشكلة
    """
    try:
        parse_event(raw)
        return True, None
    except ValidationError as e:
        errors = e.errors()
        msg = f"Validation failed: {errors}"
        logger.warning(msg)
        return False, msg
    except ValueError as e:
        msg = str(e)
        logger.warning(msg)
        return False, msg
    except Exception as e:
        msg = f"Unexpected error: {e}"
        logger.error(msg)
        return False, msg


def validate_batch(events: list) -> dict:
    """
    يتحقق من batch كامل من events.
    Returns: {"valid": [...], "invalid": [{"event": ..., "error": ...}]}
    """
    valid, invalid = [], []
    for event in events:
        ok, err = validate_event(event)
        if ok:
            valid.append(event)
        else:
            invalid.append({"event": event, "error": err})
    return {"valid": valid, "invalid": invalid}