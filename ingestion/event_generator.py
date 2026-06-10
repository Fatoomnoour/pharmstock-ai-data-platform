# ingestion/event_generator.py
# يأخد الـ simulator state ويولّد events بناءً عليه

import random
from datetime import datetime
from typing import Optional

from ingestion.schemas import ExpiryEvent, RestockEvent, ReturnEvent, SaleEvent
from ingestion.simulator import PharmacySimulator


class EventGenerator:
    """
    يأخد PharmacySimulator ويولّد validated Pydantic events.
    الـ weights بتحدد احتمالية كل نوع event — sales هي الأكثر.
    """

    EVENT_WEIGHTS = {
        "sale":    0.60,
        "restock": 0.20,
        "expiry":  0.10,
        "return":  0.10,
    }

    def __init__(self, sim: PharmacySimulator):
        self.sim = sim

    def next_event(self) -> Optional[dict]:
        """يولّد event عشوائي واقعي ويرجعه كـ dict جاهز للـ Kafka"""
        etype = random.choices(
            list(self.EVENT_WEIGHTS.keys()),
            weights=list(self.EVENT_WEIGHTS.values())
        )[0]

        generator = {
            "sale":    self._gen_sale,
            "restock": self._gen_restock,
            "expiry":  self._gen_expiry,
            "return":  self._gen_return,
        }
        event = generator[etype]()
        if event:
            self.sim.apply_sale(
                event.get("drug_id", ""),
                event.get("quantity_sold", 0)
            ) if etype == "sale" else None
        return event

    def _pick_drug(self) -> tuple:
        """يختار drug عشوائي من الـ inventory"""
        drug_id = random.choice(list(self.sim.inventory.keys()))
        item    = self.sim.inventory[drug_id]
        return drug_id, item

    def _gen_sale(self) -> Optional[dict]:
        drug_id, item = self._pick_drug()
        if item.quantity == 0:
            return None
        qty = random.randint(1, min(10, item.quantity))
        return SaleEvent(
            pharmacy_id   = self.sim.pharmacy_id,
            drug_id       = drug_id,
            drug_name     = item.drug.name,
            quantity_sold = qty,
            unit_price    = item.drug.unit_price,
            prescription  = item.drug.category in ("antibiotic", "diabetes"),
        ).model_dump()

    def _gen_restock(self) -> dict:
        drug_id, item = self._pick_drug()
        qty = random.randint(50, 200)
        self.sim.apply_restock(drug_id, qty)
        return RestockEvent(
            pharmacy_id   = self.sim.pharmacy_id,
            drug_id       = drug_id,
            drug_name     = item.drug.name,
            quantity_added= qty,
            supplier_id   = item.supplier_id,
            batch_number  = f"B{random.randint(1000,9999)}",
            expiry_date   = (
                datetime.utcnow().replace(year=datetime.utcnow().year + 2)
            ).strftime("%Y-%m-%d"),
            cost_per_unit = item.drug.unit_price * 0.6,
        ).model_dump()

    def _gen_expiry(self) -> Optional[dict]:
        expiring = self.sim.get_expiring_drugs(days=90)
        if not expiring:
            return None
        drug_id = random.choice(expiring)
        item    = self.sim.inventory[drug_id]
        days    = (item.expiry_date - datetime.utcnow()).days
        return ExpiryEvent(
            pharmacy_id     = self.sim.pharmacy_id,
            drug_id         = drug_id,
            drug_name       = item.drug.name,
            batch_number    = item.batch_no,
            expiry_date     = item.expiry_date.strftime("%Y-%m-%d"),
            days_to_expiry  = days,
            quantity_at_risk= item.quantity,
            alert_level     = "critical" if days < 30 else "warning",
        ).model_dump()

    def _gen_return(self) -> dict:
        drug_id, item = self._pick_drug()
        qty = random.randint(1, 5)
        REASONS = ["wrong_medication", "side_effects",
                   "duplicate_purchase", "doctor_changed_prescription"]
        return ReturnEvent(
            pharmacy_id      = self.sim.pharmacy_id,
            drug_id          = drug_id,
            drug_name        = item.drug.name,
            quantity_returned= qty,
            reason           = random.choice(REASONS),
            refund_amount    = qty * item.drug.unit_price,
        ).model_dump()