import logging
import os

import mlflow
import mlflow.xgboost
import numpy as np
import pandas as pd
from dotenv import load_dotenv

from ml.demand_forecasting.feature_engineering import (
    build_features,
    load_config,
    load_data,
)

load_dotenv()

logger = logging.getLogger(__name__)

logging.basicConfig(level=logging.INFO)


def load_model(cfg):

    mlflow.set_tracking_uri(cfg['mlflow']['tracking_uri'])

    try:
        uri = f"models:/{cfg['mlflow']['model_name']}/Production"

        model = mlflow.xgboost.load_model(uri)

        logger.info('Loaded Production model')

    except Exception:

        uri = f"models:/{cfg['mlflow']['model_name']}/latest"

        model = mlflow.xgboost.load_model(uri)

        logger.info('Loaded latest model (no Production stage yet)')

    return model


def predict_next_30_days(cfg):

    df = load_data(cfg)

    model = load_model(cfg)

    X, y, df_feat = build_features(df, cfg)

    latest = (
        df_feat.sort_values('signal_date')
        .groupby(['pharmacy_id', 'drug_id'])
        .last()
        .reset_index()
    )

    feature_cols = X.columns.tolist()

    results = []

    for _, row in latest.iterrows():

        last_date = pd.Timestamp(row['signal_date'])

        for offset in range(
            1,
            cfg['data']['forecast_horizon'] + 1
        ):

            future_date = last_date + pd.Timedelta(days=offset)

            feat_row = row.copy()

            feat_row['day_of_week'] = future_date.dayofweek

            feat_row['week_of_year'] = future_date.isocalendar()[1]

            feat_row['month_number'] = future_date.month

            feat_row['is_weekend'] = int(
                future_date.dayofweek >= 5
            )

            x_input = (
                pd.DataFrame([feat_row])[feature_cols]
                .fillna(0)
            )

            pred = float(
                np.clip(
                    model.predict(x_input)[0],
                    0,
                    None
                )
            )

            results.append({
                'pharmacy_id': row['pharmacy_id'],
                'drug_id': row['drug_id'],
                'forecast_date': future_date.date(),
                'predicted_qty': round(pred, 2),
                'predicted_rounded': int(round(pred)),
            })

    df_out = pd.DataFrame(results)

    os.makedirs('ml/mock_data', exist_ok=True)

    df_out.to_csv(
        'ml/mock_data/forecasts.csv',
        index=False
    )

    logger.info(
        f'Saved {len(df_out):,} predictions '
        'to ml/mock_data/forecasts.csv'
    )

    return df_out


if __name__ == '__main__':

    cfg = load_config()

    preds = predict_next_30_days(cfg)

    print(
        preds.groupby('pharmacy_id')[['predicted_qty']]
        .mean()
        .round(2)
    )
