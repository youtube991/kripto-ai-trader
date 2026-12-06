import math
import unittest
from unittest.mock import patch

import ai_engine


def make_candles(count=180):
    candles = []
    price = 100.0
    for i in range(count):
        # Smooth mixed movement gives valid positive OHLCV data for feature tests.
        price *= 1.0 + (0.0015 * math.sin(i / 4.0)) + (0.0002 * math.cos(i / 9.0))
        open_price = price * (1.0 - 0.0004 * math.sin(i / 3.0))
        high = max(open_price, price) * 1.002
        low = min(open_price, price) * 0.998
        volume = 1000.0 + (i % 13) * 25.0
        candles.append([i * 900000, open_price, high, low, price, volume])
    return candles


class AIEngineTests(unittest.TestCase):
    def test_feature_vector_has_stable_numeric_schema(self):
        features = ai_engine.feature_vector(make_candles())
        self.assertEqual(len(features), len(ai_engine.FEATURE_NAMES))
        self.assertTrue(all(math.isfinite(value) for value in features))

    def test_feature_vector_rejects_insufficient_history(self):
        with self.assertRaises(ValueError):
            ai_engine.feature_vector(make_candles(40))

    def test_candle_validation_rejects_bad_ohlc_and_duplicate_times(self):
        malformed = make_candles(70)
        malformed[20][2] = malformed[20][3] - 1
        with self.assertRaises(ValueError):
            ai_engine.feature_vector(malformed)
        duplicated = make_candles(70)
        duplicated[20][0] = duplicated[19][0]
        with self.assertRaises(ValueError):
            ai_engine.feature_vector(duplicated)

    def test_training_rows_are_chronologically_sorted(self):
        candles = make_candles(320)
        samples = ai_engine.build_training_rows([("TESTUSDT", candles)], horizon=4, step=2)
        self.assertGreater(len(samples), 50)
        timestamps = [row[0] for row in samples]
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertTrue(all(row[2] in (0, 1, 2) for row in samples))
        self.assertTrue(all(len(row) == 6 and math.isfinite(row[3]) and row[4] == "TESTUSDT" and set(row[5]) == {"1h", "4h", "8h", "24h"} for row in samples))

    def test_predict_market_requires_clear_up_probability_margin(self):
        class FakeModel:
            def predict(self, _):
                return [[0.01, 0.38, 0.61]]
        with patch.object(ai_engine, "_load_model", return_value=FakeModel()):
            with patch.object(ai_engine, "model_status", return_value={"stale": False, "freshness": "FRESH"}):
                with patch.object(ai_engine, "feature_vector", return_value=[0.0] * len(ai_engine.FEATURE_NAMES)):
                    prediction = ai_engine.predict_market(make_candles())
        self.assertEqual(prediction["decision"], "WAIT")
        self.assertEqual(prediction["model_freshness"], "FRESH")

    def test_predict_market_rejects_invalid_probability_output(self):
        class FakeModel:
            def predict(self, _):
                return [[float("nan"), 0.1, 0.9]]
        with patch.object(ai_engine, "_load_model", return_value=FakeModel()):
            with patch.object(ai_engine, "model_status", return_value={"stale": False, "freshness": "FRESH"}):
                with patch.object(ai_engine, "feature_vector", return_value=[0.0] * len(ai_engine.FEATURE_NAMES)):
                    prediction = ai_engine.predict_market(make_candles())
        self.assertIsNone(prediction)

    def test_model_status_reports_staleness_threshold(self):
        import os
        with patch.object(ai_engine, "MODEL_PATH", "/tmp/kripto-ai-test-model-freshness.txt"):
            with patch.object(ai_engine, "_load_model", return_value=object()):
                with patch("os.path.getmtime", return_value=1):
                    status = ai_engine.model_status()
        self.assertTrue(status["stale"])
        self.assertEqual(status["freshness"], "STALE")

    def test_model_status_is_not_ready_without_model_file(self):
        with patch.object(ai_engine, "MODEL_PATH", "/tmp/kripto-ai-test-model-does-not-exist.txt"):
            with patch.object(ai_engine, "_MODEL", None):
                status = ai_engine.model_status()
        self.assertFalse(status["ready"])
        self.assertEqual(status["model"], "LightGBM")


if __name__ == "__main__":
    unittest.main()
