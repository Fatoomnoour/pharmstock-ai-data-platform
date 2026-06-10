import logging
import os
import warnings

import mlflow
import mlflow.xgboost
import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.model_selection import TimeSeriesSplit

from ml.demand_forecasting.evaluate import compute_metrics
from ml.demand_forecasting.feature_engineering import (
    build_features,
    load_config,
    load_data,
)

warnings.filterwarnings("ignore")

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def build_xgb_model(cfg):
    c = cfg["xgboost"]

    return xgb.XGBRegressor(
        n_estimators=c["n_estimators"],
        max_depth=c["max_depth"],
        learning_rate=c["learning_rate"],
        subsample=c["subsample"],
        colsample_bytree=c["colsample_bytree"],
        min_child_weight=c["min_child_weight"],
        random_state=c["random_state"],
        n_jobs=c["n_jobs"],
        verbosity=0,
        objective="reg:squarederror",
        eval_metric="mae",
    )


def run_training():
    cfg = load_config()

    mlflow.set_tracking_uri(cfg["mlflow"]["tracking_uri"])

    experiment_name = cfg["mlflow"]["experiment_name"]
    artifact_root = cfg["mlflow"].get(
        "artifact_root",
        "/opt/airflow/ml/mlruns",
    )

    experiment = mlflow.get_experiment_by_name(experiment_name)

    if experiment is None:
        mlflow.create_experiment(
            name=experiment_name,
            artifact_location=artifact_root,
        )

    mlflow.set_experiment(experiment_name)

    with mlflow.start_run(run_name="xgb_demand_forecast") as run:
        df = load_data(cfg)
        X, y, df_feat = build_features(df, cfg)

        mlflow.log_params(
            {
                "model": "XGBoost",
                "n_estimators": cfg["xgboost"]["n_estimators"],
                "max_depth": cfg["xgboost"]["max_depth"],
                "learning_rate": cfg["xgboost"]["learning_rate"],
                "training_rows": len(X),
                "feature_count": X.shape[1],
            }
        )

        tscv = TimeSeriesSplit(n_splits=5)
        cv_maes = []

        for fold, (tr_idx, val_idx) in enumerate(tscv.split(X)):
            X_tr, X_val = X.iloc[tr_idx], X.iloc[val_idx]
            y_tr, y_val = y.iloc[tr_idx], y.iloc[val_idx]

            model = build_xgb_model(cfg)
            model.fit(
                X_tr,
                y_tr,
                eval_set=[(X_val, y_val)],
                verbose=False,
            )

            preds = np.clip(model.predict(X_val), 0, None)
            mae = float(np.mean(np.abs(y_val.values - preds)))

            cv_maes.append(mae)
            mlflow.log_metric(f"cv_fold_{fold}_mae", mae)

            logger.info(f"Fold {fold}: MAE = {mae:.2f}")

        avg_mae = float(np.mean(cv_maes))
        mlflow.log_metric("cv_avg_mae", avg_mae)
        logger.info(f"CV avg MAE: {avg_mae:.2f}")

        final_model = build_xgb_model(cfg)
        final_model.fit(X, y, verbose=False)

        os.makedirs("ml/mock_data", exist_ok=True)

        feat_imp = pd.Series(
            final_model.feature_importances_,
            index=X.columns,
        ).sort_values(ascending=False)

        feature_path = "ml/mock_data/feature_importance.csv"
        feat_imp.to_csv(feature_path)

        #mlflow.log_artifact(feature_path)

        top10 = feat_imp.head(10)

        logger.info("Top features:")

        for f, v in top10.items():
            logger.info(f"  {f}: {v:.4f}")
            mlflow.log_metric(f"feat_{f[:25]}", round(float(v), 4))

        cutoff = df_feat["signal_date"].max() - pd.Timedelta(days=30)
        mask = df_feat["signal_date"] > cutoff

        X_test = X[mask]
        y_test = y[mask]

        preds_test = np.clip(final_model.predict(X_test), 0, None)

        metrics = compute_metrics(y_test.values, preds_test)

        for k, v in metrics.items():
            mlflow.log_metric(k, v)

        logger.info(f"Test metrics: {metrics}")

        #mlflow.xgboost.log_model(
            #xgb_model=final_model,
            #artifact_path="xgboost_model",
            #registered_model_name=cfg["mlflow"]["model_name"],
        #)

        logger.info(f"Training complete. Run: {run.info.run_id}")
        logger.info(f'Model: {cfg["mlflow"]["model_name"]}')

        return run.info.run_id, metrics


if __name__ == "__main__":
    run_id, metrics = run_training()

    print(f"Run ID : {run_id}")
    print(f'MAE    : {metrics["mae"]}')
    print(f'MAPE   : {metrics["mape"]:.1%}')