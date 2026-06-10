import numpy as np
import pytest

from ml.demand_forecasting.evaluate import compute_metrics


class TestComputeMetrics:
    def test_perfect_prediction(self):
        y_true = np.array([10.0, 20.0, 30.0])
        y_pred = np.array([10.0, 20.0, 30.0])
        metrics = compute_metrics(y_true, y_pred)
        assert metrics["mae"] == 0.0
        assert metrics["rmse"] == 0.0
        assert metrics["mape"] == 0.0
        assert metrics["bias"] == 0.0

    def test_off_by_one(self):
        y_true = np.array([10.0, 20.0, 30.0])
        y_pred = np.array([11.0, 21.0, 31.0])
        metrics = compute_metrics(y_true, y_pred)
        assert metrics["mae"] == 1.0
        assert metrics["bias"] == 1.0

    def test_mape_with_zeros_in_true(self):
        y_true = np.array([0.0, 20.0, 30.0])
        y_pred = np.array([5.0, 20.0, 30.0])
        metrics = compute_metrics(y_true, y_pred)
        assert metrics["mape"] >= 0.0
        assert metrics["mae"] == pytest.approx(5.0 / 3, rel=1e-4)

    def test_single_element(self):
        y_true = np.array([42.0])
        y_pred = np.array([40.0])
        metrics = compute_metrics(y_true, y_pred)
        assert metrics["mae"] == 2.0
        assert metrics["rmse"] == 2.0
        assert metrics["bias"] == -2.0

    def test_large_values(self):
        y_true = np.array([1e5, 2e5, 3e5])
        y_pred = np.array([1.1e5, 2.1e5, 3.1e5])
        metrics = compute_metrics(y_true, y_pred)
        assert metrics["mae"] == pytest.approx(10000.0, rel=1e-4)
        assert metrics["mape"] == pytest.approx(0.0611, rel=1e-2)
