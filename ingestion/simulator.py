# ingestion/simulator.py
# Digital twin لصيدلية — بيولّد inventory state واقعي

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List


@dataclass
class Drug:
    drug_id:    str
    name:       str
    category:   str
    unit_price: float
    reorder_level: int = 20


@dataclass
class StockItem:
    drug:        Drug
    quantity:    int
    batch_no:    str
    expiry_date: datetime
    supplier_id: str


class PharmacySimulator:
    """
    بيعمل صيدلية افتراضية بـ inventory كامل.
    بيقدر يولّد events واقعية بناءً على الـ state الحالي.
    """

    DRUGS: List[Drug] = [
        Drug("D001", "Paracetamol 500mg", "analgesic",   2.50,  50),
        Drug("D002", "Amoxicillin 250mg", "antibiotic",   12.00, 30),
        Drug("D003", "Metformin 500mg",   "diabetes",     8.00,  40),
        Drug("D004", "Atorvastatin 20mg", "cholesterol",  25.00, 25),
        Drug("D005", "Omeprazole 20mg",   "gastric",      15.00, 30),
        Drug("D006", "Ibuprofen 400mg",   "analgesic",    5.00,  40),
        Drug("D007", "Cetirizine 10mg",   "antihistamine",7.00,  20),
        Drug("D008", "Insulin Glargine",  "diabetes",     85.00, 15),
    ]

    SUPPLIERS = ["SUP001", "SUP002", "SUP003"]
    PHARMACIES = ["PH001", "PH002", "PH003"]

    def __init__(self, pharmacy_id: str = "PH001"):
        self.pharmacy_id = pharmacy_id
        self.inventory: Dict[str, StockItem] = {}
        self._init_inventory()

    def _init_inventory(self):
        """ابدأ بـ stock واقعي"""
        for drug in self.DRUGS:
            qty = random.randint(30, 200)
            expiry = datetime.utcnow() + timedelta(days=random.randint(30, 730))
            self.inventory[drug.drug_id] = StockItem(
                drug=drug,
                quantity=qty,
                batch_no=f"B{random.randint(1000,9999)}",
                expiry_date=expiry,
                supplier_id=random.choice(self.SUPPLIERS),
            )

    def get_state(self) -> dict:
        """الـ snapshot الحالي للـ inventory"""
        return {
            did: {
                "drug_name":   item.drug.name,
                "quantity":    item.quantity,
                "expiry_date": item.expiry_date.strftime("%Y-%m-%d"),
                "days_to_exp": (item.expiry_date - datetime.utcnow()).days,
            }
            for did, item in self.inventory.items()
        }

    def apply_sale(self, drug_id: str, qty: int):
        if drug_id in self.inventory:
            self.inventory[drug_id].quantity = max(
                0, self.inventory[drug_id].quantity - qty
            )

    def apply_restock(self, drug_id: str, qty: int):
        if drug_id in self.inventory:
            self.inventory[drug_id].quantity += qty

    def get_low_stock_drugs(self) -> List[str]:
        """يرجع قائمة الأدوية اللي وصلت لـ reorder level"""
        return [
            did for did, item in self.inventory.items()
            if item.quantity <= item.drug.reorder_level
        ]

    def get_expiring_drugs(self, days: int = 90) -> List[str]:
        """يرجع الأدوية اللي هتنتهي خلال X يوم"""
        now = datetime.utcnow()
        return [
            did for did, item in self.inventory.items()
            if (item.expiry_date - now).days <= days
        ]