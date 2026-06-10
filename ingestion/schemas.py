# ingestion/schemas.py
# Pydantic v2 models — single source of truth لكل event في النظام

import uuid
from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EventType(str, Enum):
    SALE       = "sale"
    RESTOCK    = "restock"
    EXPIRY     = "expiry"
    RETURN     = "return"


class BaseEvent(BaseModel):
    """كل event لازم يكون فيه الحقول دي"""
    event_id:   str      = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    pharmacy_id: str
    timestamp:  datetime = Field(default_factory=datetime.utcnow)
    schema_version: str  = "1.0"

    model_config = ConfigDict(use_enum_values=True)


class SaleEvent(BaseEvent):
    """بيتولّد لما صيدلية تبيع دواء"""
    event_type: EventType = EventType.SALE
    drug_id:       str
    drug_name:     str
    quantity_sold: int
    unit_price:    float
    patient_id:    Optional[str] = None   # مش إلزامي
    prescription:  bool          = False

    @field_validator("quantity_sold")
    def qty_positive(cls, v):
        if v <= 0:
            raise ValueError("quantity_sold must be > 0")
        return v

    @field_validator("unit_price")
    def price_positive(cls, v):
        if v <= 0:
            raise ValueError("unit_price must be > 0")
        return v


class RestockEvent(BaseEvent):
    """بيتولّد لما يوصل شحنة من supplier"""
    event_type:       EventType = EventType.RESTOCK
    drug_id:          str
    drug_name:        str
    quantity_added:   int
    supplier_id:      str
    batch_number:     str
    expiry_date:      str          # format: YYYY-MM-DD
    cost_per_unit:    float

    @field_validator("expiry_date")
    def valid_date(cls, v):
        datetime.strptime(v, "%Y-%m-%d")
        return v


class ExpiryEvent(BaseEvent):
    """بيتولّد لما دواء يقرب من تاريخ انتهاء الصلاحية"""
    event_type:      EventType = EventType.EXPIRY
    drug_id:         str
    drug_name:       str
    batch_number:    str
    expiry_date:     str
    days_to_expiry:  int
    quantity_at_risk: int
    alert_level:     str   # "warning" | "critical"

    @field_validator("alert_level")
    def valid_alert(cls, v):
        if v not in ("warning", "critical"):
            raise ValueError("alert_level must be warning or critical")
        return v


class ReturnEvent(BaseEvent):
    """بيتولّد لما customer يرجّع دواء"""
    event_type:      EventType = EventType.RETURN
    drug_id:         str
    drug_name:       str
    quantity_returned: int
    reason:          str
    original_sale_id: Optional[str] = None
    refund_amount:   float


# ------------------- helper -------------------
EVENT_SCHEMAS = {
    "sale":    SaleEvent,
    "restock": RestockEvent,
    "expiry":  ExpiryEvent,
    "return":  ReturnEvent,
}

def parse_event(raw: dict) -> BaseEvent:
    """يأخد dict خام ويرجع validated Pydantic object"""
    etype = raw.get("event_type")
    schema = EVENT_SCHEMAS.get(etype)
    if not schema:
        raise ValueError(f"Unknown event_type: {etype}")
    return schema(**raw)