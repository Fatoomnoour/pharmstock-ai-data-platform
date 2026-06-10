from pathlib import Path

import pandas as pd
import yaml

CONFIG_PATH = Path(__file__).parent / "config.yaml"  # ← تغيير 1

def load_config():
    with open(CONFIG_PATH, encoding='utf-8') as f:
        return yaml.safe_load(f)

def load_data(cfg):
    csv_path = cfg['data']['csv_path']
    df = pd.read_csv(csv_path)
    return df

def build_features(df, cfg):
    df = df.copy()
    date_col   = cfg['data']['date_col']
    target_col = cfg['data']['target_col']

    df[date_col] = pd.to_datetime(df[date_col])
    df = df.sort_values(['pharmacy_id', 'drug_id', date_col])  # ← تغيير 2

    df['day_of_week']  = df[date_col].dt.dayofweek
    df['week_of_year'] = df[date_col].dt.isocalendar().week.astype(int)
    df['month_number'] = df[date_col].dt.month
    df['is_weekend']   = (df['day_of_week'] >= 5).astype(int)

    feature_cols = []

    for col in cfg['features']['numerical']:
        if col in df.columns:
            feature_cols.append(col)

    cat_cols = [c for c in cfg['features']['categorical'] if c in df.columns]
    if cat_cols:
        df = pd.get_dummies(df, columns=cat_cols, drop_first=True)
        encoded_cols = [
            c for c in df.columns
            if any(c.startswith(cat + '_') for cat in cat_cols)
        ]
        feature_cols.extend(encoded_cols)

    group = df.groupby(['pharmacy_id', 'drug_id'])[target_col]  # ← تغيير 3

    for lag in cfg['features']['lag_days']:
        lag_col = f'lag_{lag}'
        df[lag_col] = group.shift(lag)
        feature_cols.append(lag_col)

    for window in cfg['features']['rolling_windows']:
        roll_col = f'rolling_mean_{window}'
        df[roll_col] = group.transform(lambda x: x.rolling(window).mean())
        feature_cols.append(roll_col)

    df = df.fillna(0)

    X = df[feature_cols]
    y = df[target_col]

    return X, y, df