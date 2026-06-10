import logging
from datetime import datetime
from typing import Dict, List

from google.cloud import bigquery

from observability.config.settings import (
    BQ_DATASET_RAW,
    BQ_DATASET_STAGING,
    FRESHNESS_ERROR_HOURS,
    FRESHNESS_WARN_HOURS,
    GCP_PROJECT,
    OBSERVABILITY_TABLE,
)

logger = logging.getLogger(__name__)

CHECKS_META_TABLE = f"{GCP_PROJECT}.{BQ_DATASET_STAGING}.{OBSERVABILITY_TABLE}"


def get_bq_client() -> bigquery.Client:
    return bigquery.Client(project=GCP_PROJECT)


def check_table_freshness(
    client: bigquery.Client, table_id: str,
    hours_warn: int, hours_error: int,
) -> Dict:
    query = f"""
        SELECT
            MAX(ingestion_ts) AS last_ts,
            TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingestion_ts), HOUR) AS hours_ago
        FROM `{table_id}`
    """
    try:
        rows = client.query(query).result()
        row = list(rows)[0]
        last_ts = row.get("last_ts")
        hours_ago = row.get("hours_ago", 999)
        if last_ts is None:
            return {"table": table_id, "status": "error", "detail": "no data"}
        status = "ok"
        if hours_ago > hours_error:
            status = "error"
        elif hours_ago > hours_warn:
            status = "warn"
        return {
            "table": table_id, "status": status,
            "last_ts": str(last_ts), "hours_ago": hours_ago,
        }
    except Exception as e:
        return {"table": table_id, "status": "error", "detail": str(e)}


def check_null_ratios(
    client: bigquery.Client, table_id: str, key_columns: List[str]
) -> List[Dict]:
    results = []
    for col in key_columns:
        query = f"""
            SELECT
                COUNT(*) AS total,
                COUNTIF(`{col}` IS NULL) AS nulls,
                ROUND(
                    SAFE_DIVIDE(COUNTIF(`{col}` IS NULL), COUNT(*)) * 100, 2
                ) AS null_pct
            FROM `{table_id}`
        """
        try:
            rows = client.query(query).result()
            row = list(rows)[0]
            total = row["total"]
            nulls = row["nulls"]
            null_pct = float(row["null_pct"]) if row["null_pct"] else 0.0
            status = "ok"
            if null_pct > 5:
                status = "error"
            elif null_pct > 1:
                status = "warn"
            results.append({
                "table": table_id, "column": col,
                "total": total, "nulls": nulls,
                "null_pct": null_pct, "status": status,
            })
        except Exception as e:
            results.append({
                "table": table_id, "column": col,
                "status": "error", "detail": str(e),
            })
    return results


def run_all_quality_checks() -> Dict:
    client = get_bq_client()
    now = datetime.utcnow()

    raw_tables = [
        f"{GCP_PROJECT}.{BQ_DATASET_RAW}.fact_sales_raw",
        f"{GCP_PROJECT}.{BQ_DATASET_RAW}.fact_inventory_raw",
        f"{GCP_PROJECT}.{BQ_DATASET_RAW}.fact_expiry_alerts",
    ]

    freshness_results = []
    for table in raw_tables:
        result = check_table_freshness(
            client, table, FRESHNESS_WARN_HOURS, FRESHNESS_ERROR_HOURS
        )
        freshness_results.append(result)

    null_results = []
    for table in raw_tables:
        null_results.extend(
            check_null_ratios(client, table, ["event_id", "pharmacy_id", "drug_id"])
        )

    run_id = now.strftime("%Y%m%d_%H%M%S")
    summary = {
        "run_id": run_id,
        "timestamp": str(now),
        "freshness": freshness_results,
        "null_checks": null_results,
        "tables_checked": len(raw_tables),
    }

    try:
        log_to_bigquery(client, summary)
    except Exception as e:
        logger.error(f"Failed to log observability results: {e}")

    return summary


def log_to_bigquery(client: bigquery.Client, summary: Dict) -> None:
    table_ref = f"{GCP_PROJECT}.{BQ_DATASET_STAGING}.{OBSERVABILITY_TABLE}"
    rows = []
    for f in summary.get("freshness", []):
        rows.append({
            "run_id": summary["run_id"],
            "check_type": "freshness",
            "target": f["table"],
            "status": f["status"],
            "detail": f.get("hours_ago", f.get("detail", "")),
            "checked_at": summary["timestamp"],
        })
    for n in summary.get("null_checks", []):
        rows.append({
            "run_id": summary["run_id"],
            "check_type": "null_ratio",
            "target": f"{n['table']}.{n['column']}",
            "status": n["status"],
            "detail": f"nulls={n.get('nulls')} pct={n.get('null_pct')}%",
            "checked_at": summary["timestamp"],
        })
    if rows:
        errors = client.insert_rows_json(table_ref, rows)
        if errors:
            logger.error(f"Insert errors: {errors}")
