# streaming/jobs/expiry_alert_job.py

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.alert_engine import send_alert
from streaming.bigquery_writer import BigQueryWriter


def run_expiry_alert_job(batch_df: DataFrame, batch_id: int):
    """
    يفلتر الـ expiry events الحرجة ويكتبهم على BQ
    ويبعت Slack alert لكل critical drug.
    """
    enriched = batch_df.withColumn(
        "urgency_score",
        F.when(F.col("days_to_expiry") <= 7,  3)
         .when(F.col("days_to_expiry") <= 30, 2)
         .otherwise(1)
    ).withColumn("batch_id", F.lit(batch_id))

    BigQueryWriter().write(enriched, "expiry_alerts_enriched")

    critical = enriched.filter(F.col("urgency_score") == 3)
    for row in critical.collect():
        send_alert(
            level="critical",
            title=f"URGENT Expiry: {row.drug_name}",
            message=(
                f"Expires in {row.days_to_expiry} days! "
                f"{row.quantity_at_risk} units at risk"
            ),
        )

