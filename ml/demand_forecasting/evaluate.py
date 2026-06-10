import logging

import mlflow
import numpy as np
import pandas as pd
from sklearn.metrics import mean_absolute_error, mean_squared_error

logger = logging.getLogger(__name__)


def compute_metrics(y_true, y_pred):
    mae  = mean_absolute_error(y_true, y_pred)
    rmse = np.sqrt(mean_squared_error(y_true, y_pred))
    mask = y_true > 0
    mape = (
        float(np.mean(np.abs((y_true[mask] - y_pred[mask]) / y_true[mask])))
        if mask.sum() > 0 else 0.0
    )
    bias = float(np.mean(y_pred - y_true))
    return {
        'mae':  round(float(mae),  4),
        'rmse': round(float(rmse), 4),
        'mape': round(float(mape), 4),
        'bias': round(float(bias), 4),
    }


def compare_runs(experiment_name, tracking_uri, top_n=5):
    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.tracking.MlflowClient()
    exp = client.get_experiment_by_name(experiment_name)
    if not exp:
        print(f'Experiment not found: {experiment_name}')
        return pd.DataFrame()
    runs = client.search_runs(
        experiment_ids=[exp.experiment_id],
        order_by=['metrics.mae ASC'],
        max_results=top_n,
    )
    rows = []
    for run in runs:
        rows.append({
            'run_id':     run.info.run_id[:8],
            'mae':        run.data.metrics.get('mae'),
            'rmse':       run.data.metrics.get('rmse'),
            'mape':       run.data.metrics.get('mape'),
            'cv_avg_mae': run.data.metrics.get('cv_avg_mae'),
        })
    df = pd.DataFrame(rows).sort_values('mae')
    print(df.to_string(index=False))
    return df


if __name__ == '__main__':
    from ml.demand_forecasting.feature_engineering import load_config
    cfg = load_config()
    compare_runs(cfg['mlflow']['experiment_name'], cfg['mlflow']['tracking_uri'])