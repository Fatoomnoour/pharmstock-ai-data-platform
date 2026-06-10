import json
import logging
import os
import re

from rag.retriever import Retriever

logger = logging.getLogger(__name__)

logging.basicConfig(level=logging.WARNING)
logging.getLogger("chromadb.telemetry.product.posthog").setLevel(logging.CRITICAL)
logging.getLogger("chromadb.segment.impl.vector.local_persistent_hnsw").setLevel(logging.ERROR)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


DISCLAIMER = (
    "⚠️ تنبيه مهم: هذه المعلومات للإرشاد فقط. "
    "يرجى استشارة الصيدلي أو الطبيب قبل تناول أي دواء. "
    "Important: This is for guidance only. "
    "Consult a pharmacist or doctor before taking any medication."
)

SYMPTOM_JSON = "rag/data/symptoms.json"

SYMPTOM_KEYWORDS = [
    (r"صداع", "headache"),
    (r"\bheadache\b", "headache"),
    (r"حمى|حراره|سخونه|حرارة", "fever"),
    (r"\bfever\b", "fever"),
    (r"الم.*جسم|جسمي|آلام|ألم.*جسم", "body_pain"),
    (r"\bbody pain\b|\bmuscle ache\b", "body_pain"),
    (r"حساسيه|تحسس|حساسية", "allergy"),
    (r"\ballergy\b", "allergy"),
    (r"حكة|هرش", "itching"),
    (r"\bitching\b|\bitch\b", "itching"),
    (r"معدة|بطن|الم في المعدة|وجع بطن|المعده", "stomach_pain"),
    (r"\bstomach\b", "stomach_pain"),
    (r"حموضه|حرقة|حموضة", "heartburn"),
    (r"\bheartburn\b|\bacidity\b", "heartburn"),
    (r"كحه|سعال|كحة", "cough"),
    (r"\bcough\b", "cough"),
    (r"اسنان|الم في الاسنان|وجع اسنان|ضرس|أسنان", "toothache"),
    (r"\btoothache\b", "toothache"),
    (r"مفاصل|الم في المفاصل|المفاصل", "joint_pain"),
    (r"\bjoint pain\b", "joint_pain"),
    (r"زكام|رشح", "cold"),
    (r"\bcold\b", "cold"),
    (r"برد|دور برد|انفلونزا|أنفلونزا", "flu"),
    (r"\bflu\b", "flu"),
    (r"إمساك|امساك", "constipation"),
    (r"\bconstipation\b", "constipation"),
    (r"إسهال|اسهال", "diarrhea"),
    (r"\bdiarrhea\b", "diarrhea"),
    (r"إرهاق|تعب|ارهاق", "fatigue"),
    (r"\bfatigue\b|\btired\b", "fatigue"),
    (r"الم|ألم|وجع", "pain_general"),
    (r"\bpain\b", "pain_general"),
]

DRUG_KEYWORDS = [
    (r"باندول|بانادول|panadol", "D001"),
    (r"باراسيتامول|paracetamol|acetaminophen", "D001"),
    (r"بروفين|brufen|ايبوبروفين|ibuprofen|advil", "D006"),
    (r"أموكسيسيلين|amoxicillin|amoxil", "D002"),
    (r"سيتريزين|cetirizine|zyrtec", "D007"),
    (r"اوميبرازول|omeprazole|prilosec", "D005"),
    (r"ميتفورمين|metformin|glucophage", "D003"),
    (r"لوسارتان|losartan|cozaar", "D004"),
    (r"سلفاسالازين|sulfasalazine|azulfidine", "D008"),
]

RULES = [
    # Symptom rules first (more specific patterns before generic drug words)
    (
        r"صداع|headache|حمى|fever|حساسيه|allergy|كحه|cough|"
        r"زكام|cold|حموضه|heartburn|الم|pain|إسهال|diarrhea|"
        r"إمساك|constipation|إرهاق|fatigue|حكة|itching|برد|flu|"
        r"symptom|اعراض|sick|مريض|تعب|وجع|حراره|سخونه|رشح|"
        r"مفاصل|اسنان|ضرس|معدة|هرش|تحسس|حرقة|انفلونزا",
        "symptom_advice",
    ),
    (r"low.?stock|reorder|مخزون|ناقص|تخزين", "stock_alert"),
    (r"forecast|predict|توقع|متوقع", "forecast"),
    (r"sales|sold|مبيعات|بيع|باع", "sales"),
    (r"pharmacy|PH|صيدليه", "pharmacy"),
    (r"drug|medicine|دواء|دوا|دوي|علاج|D00|"
     r"باندول|بانادول|panadol|باراسيتامول|paracetamol|"
     r"بروفين|brufen|ايبوبروفين|ibuprofen|"
     r"أموكسيسيلين|amoxicillin|سيتريزين|cetirizine|"
     r"اوميبرازول|omeprazole|فيتامين|vitamin",
     "drug_info"),
]


def classify(question):

    for pattern, label in RULES:
        if re.search(
            pattern,
            question,
            re.IGNORECASE,
        ):
            return label

    return "general"


def find_symptom_advice(question):
    if not os.path.exists(SYMPTOM_JSON):
        return None
    with open(SYMPTOM_JSON, encoding="utf-8") as f:
        symptoms = json.load(f)
    matched = None
    for pattern, key in SYMPTOM_KEYWORDS:
        if re.search(pattern, question, re.IGNORECASE):
            for s in symptoms:
                eng = s["symptom_en"].replace(" ", "_")
                if eng == key:
                    matched = s
                    break
            break
    if matched:
        return (
            f"**{matched['symptom_ar']} / {matched['symptom_en']}**\n\n"
            f"الدواء: {', '.join(matched['related_drugs']) if matched['related_drugs'] else 'نصيحة عامة'}\n\n"
            f"{matched['advice_ar']}\n\n"
            f"{matched['advice_en']}\n\n"
            f"{DISCLAIMER}"
        )
    return None


def find_drug_by_brand(question):
    drug_json = "rag/data/drug_info.json"
    if not os.path.exists(drug_json):
        return None
    with open(drug_json, encoding="utf-8") as f:
        drugs = json.load(f)
    for pattern, drug_id in DRUG_KEYWORDS:
        if re.search(pattern, question, re.IGNORECASE):
            for d in drugs:
                if d["id"] == drug_id:
                    return (
                        f"**{d['name']} ({d['id']})**\n\n"
                        f"{d['description']}\n\n"
                        f"التخزين: {d['storage']}\n"
                        f"المورد: {d['supplier']}\n"
                        f"التصنيف: {d['category']}"
                    )
    return None


def symptom_answer(question, context):
    direct = find_symptom_advice(question)
    if direct:
        return direct
    lines = [line for line in context.strip().split(chr(10)) if line.strip()]
    advice = [line for line in lines if "Advice" in line or "symptom" in line.lower()]
    if advice:
        return DISCLAIMER + "\n\n" + chr(10).join(advice)
    if lines:
        return DISCLAIMER + "\n\n" + chr(10).join(lines[:3])
    return (
        DISCLAIMER
        + "\n\nلم نتمكن من إيجاد معلومات لهذا العرض. يرجى استشارة الصيدلي مباشرة. / "
        + "We could not find information for this symptom. "
        "Please consult a pharmacist directly."
    )


def rule_based_answer(question, context):

    intent = classify(question)

    if intent == "symptom_advice":
        direct = find_symptom_advice(question)
        if direct:
            return direct
        return symptom_answer(question, context)

    if intent == "drug_info":
        direct = find_drug_by_brand(question)
        if direct:
            return direct

    lines = [line for line in context.strip().split(chr(10)) if line.strip()]

    if intent == "stock_alert":
        alerts = [
            line
            for line in lines
            if any(
                w in line.lower()
                for w in [
                    "low",
                    "reorder",
                    "out_of_stock",
                ]
            )
        ]

        return (
            ("Stock alerts:\n" + chr(10).join(alerts))
            if alerts
            else ("All stock levels appear healthy.")
        )

    elif intent == "forecast":
        fc = [
            line
            for line in lines
            if any(
                w in line.lower()
                for w in [
                    "forecast",
                    "expected",
                    "predicted",
                ]
            )
        ]

        return (
            ("Forecast summary:\n" + chr(10).join(fc))
            if fc
            else ("Run: python -m ml.demand_forecasting.predict")
        )

    elif intent == "sales":
        sales_lines = [line for line in lines if "sales" in line.lower()]

        return (
            ("Sales data:\n" + chr(10).join(sales_lines))
            if sales_lines
            else ("No sales data found.")
        )

    return (
        ("Relevant data:\n" + chr(10).join(lines[:3]))
        if lines
        else ("No data available.")
    )


class PharmacyBot:
    def __init__(self):

        print("Loading knowledge base...")

        self.retriever = Retriever()

        self.history = []

        print("PharmBot ready")

    def chat(self, question):

        intent = classify(question)

        context = self.retriever.retrieve(
            question,
            n=4,
            intent=intent,
        )

        answer = rule_based_answer(
            question,
            context,
        )

        self.history.append(
            {
                "q": question,
                "a": answer,
            }
        )

        return answer

    def reset(self):

        self.history = []


def run_cli():

    print("PharmBot - Local Mode")

    bot = PharmacyBot()

    while True:
        try:
            q = input("You: ").strip()

        except (KeyboardInterrupt, EOFError):
            break

        if q.lower() == "quit":
            break

        if q.lower() == "reset":
            bot.reset()
            continue

        print(f"PharmBot: {bot.chat(q)}")


if __name__ == "__main__":
    run_cli()
