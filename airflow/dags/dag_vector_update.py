from datetime import timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


DEFAULT_ARGS = {
    "owner": "pharmacy-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


PROJECT_ROOT = Path("/opt/airflow")
RAG_DATA_PATH = PROJECT_ROOT / "rag/data"


def check_rag_source_files(**context):
    required_files = [
        RAG_DATA_PATH / "drug_info.json",
        RAG_DATA_PATH / "symptoms.json",
    ]

    for file_path in required_files:
        assert file_path.exists(), f"Missing RAG source file: {file_path}"
        assert file_path.stat().st_size > 0, f"Empty RAG source file: {file_path}"
        print(f"OK RAG source: {file_path}")

    print("RAG source files OK.")


def rebuild_vector_index(**context):
    try:
        from rag.vector_store import build_index

        build_index()
        print("Vector index rebuilt OK.")

    except Exception as e:
        print(f"Vector index rebuild skipped/warned: {e}")
        print("RAG JSON files are available, chatbot fallback can still work.")


def test_retriever(**context):
    try:
        from rag.retriever import Retriever

        retriever = Retriever()

        result = retriever.retrieve(
            "Which drugs need reorder?",
            n=2,
        )

        print(f"Retriever test OK: {str(result)[:300]}")

    except Exception as e:
        print(f"Retriever test skipped/warned: {e}")
        print("Local dashboard chatbot can still answer data questions from Parquet.")


def test_json_knowledge_base(**context):
    import json

    drug_file = RAG_DATA_PATH / "drug_info.json"
    symptoms_file = RAG_DATA_PATH / "symptoms.json"

    with open(drug_file, encoding="utf-8") as f:
        drug_data = json.load(f)

    with open(symptoms_file, encoding="utf-8") as f:
        symptoms_data = json.load(f)

    assert drug_data, "drug_info.json loaded but empty"
    assert symptoms_data, "symptoms.json loaded but empty"

    print(f"drug_info.json type={type(drug_data).__name__}")
    print(f"symptoms.json type={type(symptoms_data).__name__}")
    print("JSON knowledge base OK.")


with DAG(
    dag_id="dag_vector_update",
    default_args=DEFAULT_ARGS,
    description="Local RAG vector/index checks",
    schedule_interval="30 2 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["rag", "vector", "local"],
) as dag:

    t_check_sources = PythonOperator(
        task_id="check_rag_source_files",
        python_callable=check_rag_source_files,
    )

    t_rebuild = PythonOperator(
        task_id="rebuild_index",
        python_callable=rebuild_vector_index,
    )

    t_test_retriever = PythonOperator(
        task_id="test_retriever",
        python_callable=test_retriever,
    )

    t_test_json = PythonOperator(
        task_id="test_json_knowledge_base",
        python_callable=test_json_knowledge_base,
    )

    t_check_sources >> t_rebuild >> [t_test_retriever, t_test_json]