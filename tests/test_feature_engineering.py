import pandas as pd

from ml.demand_forecasting.feature_engineering import load_config


def test_load_config_returns_dict():
    cfg = load_config()
    assert isinstance(cfg, dict)
    assert "data" in cfg
    assert "features" in cfg
    assert "xgboost" in cfg
    assert "mlflow" in cfg
    assert "registry" in cfg


def test_config_has_required_keys():
    cfg = load_config()
    assert cfg["data"]["target_col"] == "daily_qty_sold"
    assert cfg["data"]["forecast_horizon"] == 30
    assert cfg["xgboost"]["n_estimators"] == 300
    assert cfg["mlflow"]["experiment_name"] == "pharmacy_demand_xgb"
    assert cfg["registry"]["mae_max"] == 15.0


class TestBuildFeatures:
    def test_feature_columns_generated(self):
        from ml.demand_forecasting.feature_engineering import build_features

        df = pd.DataFrame({
            "signal_date": pd.date_range("2024-01-01", periods=100, freq="D"),
            "pharmacy_id": ["PHARM_001"] * 100,
            "drug_id": ["D001"] * 100,
            "drug_name": ["Paracetamol"] * 100,
            "daily_qty_sold": range(10, 110),
            "category": ["analgesic"] * 100,
            "season": ["winter"] * 100,
            "demand_velocity": ["medium"] * 100,
            "stock_status": ["healthy"] * 100,
            "current_stock": [200] * 100,
            "reorder_urgency_score": [0.0] * 100,
        })
        cfg = load_config()
        X, y, df_feat = build_features(df, cfg)

        assert len(X) == len(df)
        assert len(y) == len(df)
        assert "lag_1" in X.columns
        assert "lag_7" in X.columns
        assert "rolling_mean_7" in X.columns

    def test_groupby_respects_pharmacy_drug(self):
        from ml.demand_forecasting.feature_engineering import build_features

        df = pd.DataFrame({
            "signal_date": (
                pd.date_range("2024-01-01", periods=10, freq="D").tolist() * 2
            ),
            "pharmacy_id": (["PHARM_001"] * 10) + (["PHARM_002"] * 10),
            "drug_id": (["D001"] * 10) + (["D002"] * 10),
            "drug_name": (["DrugA"] * 10) + (["DrugB"] * 10),
            "daily_qty_sold": range(20),
            "category": ["analgesic"] * 20,
            "season": ["winter"] * 20,
            "demand_velocity": ["medium"] * 20,
            "stock_status": ["healthy"] * 20,
            "current_stock": [200] * 20,
            "reorder_urgency_score": [0.0] * 20,
        })
        cfg = load_config()
        X, y, _ = build_features(df, cfg)
        assert len(X) == 20
        assert len(y) == 20
