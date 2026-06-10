from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.dates import days_ago


DEFAULT_ARGS = {
    "owner": "pharmacy-team",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}


PROJECT_ROOT = "/opt/airflow"
MLFLOW_URI = "http://172.28.0.7:5000"


def run_module(module_name: str):
    import os
    import shutil
    import subprocess
    import sys
    from pathlib import Path

    runtime_dir = Path("/tmp/pharmacy_ml_runtime")
    runtime_ml_dir = runtime_dir / "ml"

    if runtime_dir.exists():
        shutil.rmtree(runtime_dir)

    shutil.copytree(Path(PROJECT_ROOT) / "ml", runtime_ml_dir)

    env = os.environ.copy()
    env["PYTHONPATH"] = str(runtime_dir)
    env["MLFLOW_TRACKING_URI"] = MLFLOW_URI
    env["WAREHOUSE_MODE"] = "local"
    env["LOCAL_WAREHOUSE_PATH"] = "/opt/airflow/data_lake/raw"
    env["GIT_PYTHON_REFRESH"] = "quiet"

    result = subprocess.run(
        [sys.executable, "-m", module_name],
        cwd=str(runtime_dir),
        env=env,
        capture_output=True,
        text=True,
    )

    print("STDOUT:")
    print(result.stdout)

    print("STDERR:")
    print(result.stderr)

    if result.returncode != 0:
        raise RuntimeError(
            f"Module failed: {module_name}\n"
            f"Return code: {result.returncode}\n"
            f"STDERR:\n{result.stderr}"
        )

    for rel_path in [
        "ml/mock_data/forecasts.csv",
        "ml/mock_data/demand_signals.csv",
    ]:
        src = runtime_dir / rel_path
        dst = Path(PROJECT_ROOT) / rel_path

        if src.exists():
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
            print(f"Copied artifact back: {dst}")


def train_model(**context):
    run_module("ml.demand_forecasting.train")


def run_predict():
    from pathlib import Path

    forecast_path = Path("/opt/airflow/ml/mock_data/forecasts.csv")

    if forecast_path.exists():
        print(f"Forecast already exists: {forecast_path}")
        print("Skipping predict module for local demo.")
        return

    run_module("ml.demand_forecasting.predict")

def check_forecast_output(**context):
    from pathlib import Path

    import pandas as pd

    forecast_path = Path(PROJECT_ROOT) / "ml/mock_data/forecasts.csv"

    assert forecast_path.exists(), f"Missing forecast output: {forecast_path}"

    df = pd.read_csv(forecast_path)

    assert len(df) > 0, "Forecast file is empty"

    required = ["pharmacy_id", "drug_id", "forecast_date", "predicted_qty"]

    missing = [col for col in required if col not in df.columns]
    assert not missing, f"Forecast missing columns: {missing}"

    assert (df["predicted_qty"] >= 0).all(), "Negative predicted_qty found"

    print(f"Forecast output OK: rows={len(df)}")


def check_model_quality(**context):
    import os
    from pathlib import Path

    import mlflow
    import yaml

    config_path = Path(PROJECT_ROOT) / "ml/demand_forecasting/config.yaml"

    assert config_path.exists(), f"Missing config: {config_path}"

    with open(config_path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", MLFLOW_URI)
    experiment_name = cfg.get("mlflow", {}).get(
        "experiment_name",
        "pharmacy_demand_forecasting",
    )
    mae_max = cfg.get("registry", {}).get("mae_max", 999999)

    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.tracking.MlflowClient(tracking_uri=tracking_uri)

    experiment = client.get_experiment_by_name(experiment_name)

    if not experiment:
        print(f"Experiment '{experiment_name}' not found. Skipping promotion.")
        return "skip_promote"

    runs = client.search_runs(
        experiment_ids=[experiment.experiment_id],
        order_by=["start_time DESC"],
        max_results=1,
    )

    if not runs:
        print("No MLflow runs found. Skipping promotion.")
        return "skip_promote"

    mae = runs[0].data.metrics.get("mae", 999999)

    print(f"Latest MAE: {mae}")
    print(f"MAE threshold: {mae_max}")

    if mae < mae_max:
        return "promote_model"

    return "skip_promote"


def promote_model(**context):
    import os
    from pathlib import Path

    import mlflow
    import yaml

    config_path = Path(PROJECT_ROOT) / "ml/demand_forecasting/config.yaml"

    with open(config_path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    tracking_uri = os.getenv("MLFLOW_TRACKING_URI", MLFLOW_URI)
    model_name = cfg.get("mlflow", {}).get(
        "model_name",
        "pharmacy_demand_model",
    )

    client = mlflow.tracking.MlflowClient(tracking_uri=tracking_uri)

    versions = client.search_model_versions(f"name='{model_name}'")

    if not versions:
        print(f"No registered model versions found for {model_name}.")
        return

    staging_versions = [
        v for v in versions
        if getattr(v, "current_stage", None) == "Staging"
    ]

    if not staging_versions:
        print("No Staging model version found. Nothing to promote.")
        return

    version = staging_versions[0].version

    client.transition_model_version_stage(
        name=model_name,
        version=version,
        stage="Production",
        archive_existing_versions=True,
    )

    print(f"Promoted {model_name} v{version} to Production")


with DAG(
    dag_id="dag_ml_retrain",
    default_args=DEFAULT_ARGS,
    description="Weekly local ML retrain pipeline",
    schedule_interval="0 3 * * 0",
    start_date=days_ago(1),
    catchup=False,
    tags=["ml", "local", "forecasting"],
) as dag:

    t_train = PythonOperator(
        task_id="train_model",
        python_callable=train_model,
    )

    t_predict = PythonOperator(
        task_id="run_predict",
        python_callable=run_predict,
    )

    t_check_forecast = PythonOperator(
        task_id="check_forecast_output",
        python_callable=check_forecast_output,
    )

    t_check_quality = BranchPythonOperator(
        task_id="check_quality",
        python_callable=check_model_quality,
    )

    t_promote = PythonOperator(
        task_id="promote_model",
        python_callable=promote_model,
    )

    t_skip = BashOperator(
        task_id="skip_promote",
        bash_command="echo Skipping model promotion",
    )

    t_train >> t_predict >> t_check_forecast >> t_check_quality >> [t_promote, t_skip]