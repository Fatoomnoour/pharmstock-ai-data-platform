import logging
from datetime import datetime
from typing import Dict

from google.cloud import bigquery

from observability.config.settings import DAG_SUCCESS_THRESHOLD, GCP_PROJECT

logger = logging.getLogger(__name__)


def get_bq_client() -> bigquery.Client:
    return bigquery.Client(project=GCP_PROJECT)


def check_airflow_dag_runs(
    client: bigquery.Client, dag_id: str, days_back: int = 7
) -> Dict:
    query = f"""
        SELECT
            COUNT(*) AS total_runs,
            COUNTIF(state = 'success') AS success_runs,
            COUNTIF(state = 'failed') AS failed_runs,
            ROUND(
                SAFE_DIVIDE(COUNTIF(state = 'success'), COUNT(*)) * 100, 2
            ) AS success_rate
        FROM `{GCP_PROJECT}.airflow_backup.dag_run`
        WHERE dag_id = @dag_id
          AND execution_date >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @days DAY)
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("dag_id", "STRING", dag_id),
            bigquery.ScalarQueryParameter("days", "INT64", days_back),
        ]
    )
    try:
        rows = client.query(query, job_config=job_config).result()
        row = list(rows)[0]
        total = row["total_runs"]
        rate = float(row["success_rate"]) if row["success_rate"] else 100.0
        status = "ok"
        if total > 0 and rate < DAG_SUCCESS_THRESHOLD * 100:
            status = "error"
        return {
            "dag_id": dag_id,
            "total_runs": total,
            "success_rate": rate,
            "status": status,
            "period_days": days_back,
        }
    except Exception as e:
        return {"dag_id": dag_id, "status": "error", "detail": str(e)}


def check_latest_dag_duration(client: bigquery.Client, dag_id: str) -> Dict:
    query = f"""
        SELECT
            dag_id,
            execution_date,
            TIMESTAMP_DIFF(end_date, start_date, SECOND) AS duration_sec
        FROM `{GCP_PROJECT}.airflow_backup.dag_run`
        WHERE dag_id = @dag_id
          AND state = 'success'
        ORDER BY execution_date DESC
        LIMIT 1
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("dag_id", "STRING", dag_id)]
    )
    try:
        rows = client.query(query, job_config=job_config).result()
        row = list(rows)[0]
        return {"dag_id": dag_id, "duration_sec": row["duration_sec"], "status": "ok"}
    except Exception as e:
        return {"dag_id": dag_id, "status": "error", "detail": str(e)}


def run_pipeline_health_checks() -> Dict:
    client = get_bq_client()
    dags = ["dag_dbt_daily", "dag_ml_retrain", "dag_vector_update", "dag_data_quality"]

    results = []
    for dag_id in dags:
        result = check_airflow_dag_runs(client, dag_id)
        results.append(result)
        dur = check_latest_dag_duration(client, dag_id)
        results.append(dur)

    errors = [r for r in results if r.get("status") == "error"]
    return {
        "timestamp": str(datetime.utcnow()),
        "dags_checked": dags,
        "checks": results,
        "error_count": len(errors),
        "overall_status": "error" if errors else "ok",
    }
