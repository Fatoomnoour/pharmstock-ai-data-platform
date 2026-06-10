
import pytest

from ingestion.schemas import (
    EventType,
    ExpiryEvent,
    RestockEvent,
    ReturnEvent,
    SaleEvent,
    parse_event,
)


class TestSaleEvent:
    def test_valid_sale(self):
        e = SaleEvent(
            event_type="sale",
            pharmacy_id="PHARM_001",
            drug_id="D001",
            drug_name="Paracetamol",
            quantity_sold=5,
            unit_price=10.50,
        )
        assert e.event_type == EventType.SALE
        assert e.quantity_sold == 5
        assert e.prescription is False
        assert e.event_id is not None

    def test_zero_quantity_raises(self):
        with pytest.raises(ValueError):
            SaleEvent(
                event_type="sale",
                pharmacy_id="PHARM_001",
                drug_id="D001",
                drug_name="Paracetamol",
                quantity_sold=0,
                unit_price=10.50,
            )

    def test_negative_price_raises(self):
        with pytest.raises(ValueError):
            SaleEvent(
                event_type="sale",
                pharmacy_id="PHARM_001",
                drug_id="D001",
                drug_name="Paracetamol",
                quantity_sold=5,
                unit_price=-1.0,
            )


class TestRestockEvent:
    def test_valid_restock(self):
        e = RestockEvent(
            event_type="restock",
            pharmacy_id="PHARM_001",
            drug_id="D001",
            drug_name="Paracetamol",
            quantity_added=100,
            supplier_id="SUP_001",
            batch_number="B2024-001",
            expiry_date="2026-12-31",
            cost_per_unit=5.0,
        )
        assert e.quantity_added == 100
        assert e.event_type == EventType.RESTOCK

    def test_invalid_expiry_date_raises(self):
        with pytest.raises(ValueError):
            RestockEvent(
                event_type="restock",
                pharmacy_id="PHARM_001",
                drug_id="D001",
                drug_name="Paracetamol",
                quantity_added=100,
                supplier_id="SUP_001",
                batch_number="B2024-001",
                expiry_date="not-a-date",
                cost_per_unit=5.0,
            )


class TestExpiryEvent:
    def test_valid_expiry(self):
        e = ExpiryEvent(
            event_type="expiry",
            pharmacy_id="PHARM_001",
            drug_id="D001",
            drug_name="Paracetamol",
            batch_number="B2024-001",
            expiry_date="2026-06-01",
            days_to_expiry=30,
            quantity_at_risk=50,
            alert_level="warning",
        )
        assert e.alert_level == "warning"
        assert e.days_to_expiry == 30

    def test_invalid_alert_level_raises(self):
        with pytest.raises(ValueError):
            ExpiryEvent(
                event_type="expiry",
                pharmacy_id="PHARM_001",
                drug_id="D001",
                drug_name="Paracetamol",
                batch_number="B2024-001",
                expiry_date="2026-06-01",
                days_to_expiry=30,
                quantity_at_risk=50,
                alert_level="invalid",
            )


class TestReturnEvent:
    def test_valid_return(self):
        e = ReturnEvent(
            event_type="return",
            pharmacy_id="PHARM_001",
            drug_id="D001",
            drug_name="Paracetamol",
            quantity_returned=2,
            reason="expired",
            refund_amount=21.0,
        )
        assert e.quantity_returned == 2
        assert e.refund_amount == 21.0

    def test_return_with_original_sale(self):
        e = ReturnEvent(
            event_type="return",
            pharmacy_id="PHARM_001",
            drug_id="D001",
            drug_name="Paracetamol",
            quantity_returned=1,
            reason="damaged",
            original_sale_id="sale-123",
            refund_amount=10.50,
        )
        assert e.original_sale_id == "sale-123"


class TestParseEvent:
    def test_parse_sale_event(self):
        raw = {
            "event_type": "sale",
            "pharmacy_id": "PHARM_001",
            "drug_id": "D001",
            "drug_name": "Paracetamol",
            "quantity_sold": 3,
            "unit_price": 15.0,
        }
        e = parse_event(raw)
        assert isinstance(e, SaleEvent)
        assert e.quantity_sold == 3

    def test_parse_unknown_type_raises(self):
        raw = {"event_type": "unknown"}
        with pytest.raises(ValueError, match="Unknown event_type"):
            parse_event(raw)

    def test_parse_missing_required_field(self):
        raw = {"event_type": "sale", "pharmacy_id": "PHARM_001"}
        with pytest.raises(ValueError):
            parse_event(raw)
