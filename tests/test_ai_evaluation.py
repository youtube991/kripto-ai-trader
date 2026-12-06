import unittest
from ai_evaluation import evaluate_predictions, summarize_dataset

class AIEvaluationTests(unittest.TestCase):
    def test_fee_aware_backtest_reports_metrics_and_qualifies_only_with_edge(self):
        samples = [(i * 3600000, [], 2, 0.01) for i in range(12)]
        predictions = [[0.10, 0.10, 0.80] for _ in samples]
        result = evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20, min_confidence=0.60)
        self.assertEqual(result["backtest"]["trades"], 12)
        self.assertGreater(result["backtest"]["net_return_pct"], 0)
        self.assertEqual(result["backtest"]["max_drawdown_pct"], 0)
        self.assertTrue(result["backtest"]["qualified"])
        self.assertIn("macro_f1", result)
        self.assertIn("confusion_matrix", result)

    def test_low_confidence_predictions_stay_out_of_backtest(self):
        samples = [(i * 3600000, [], 2, 0.02) for i in range(12)]
        predictions = [[0.20, 0.45, 0.35] for _ in samples]
        result = evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20, min_confidence=0.60)
        self.assertEqual(result["backtest"]["trades"], 0)
        self.assertFalse(result["backtest"]["qualified"])

    def test_sideways_probability_blocks_weak_up_signal(self):
        samples = [(i * 3600000, [], 2, 0.02, "BTCUSDT") for i in range(12)]
        predictions = [[0.05, 0.34, 0.61] for _ in samples]
        result = evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20,
                                      min_confidence=0.60, min_up_margin=0.30)
        self.assertEqual(result["backtest"]["trades"], 0)
        self.assertFalse(result["backtest"]["qualified"])

    def test_costs_can_turn_a_gross_win_into_a_net_loss(self):
        samples = [(i * 3600000, [], 2, 0.001) for i in range(12)]
        predictions = [[0.10, 0.10, 0.80] for _ in samples]
        result = evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20, min_confidence=0.60)
        self.assertLess(result["backtest"]["net_return_pct"], 0)
        self.assertFalse(result["backtest"]["qualified"])

    def test_evaluation_reports_baseline_precision_and_signal_coverage(self):
        samples = [(i * 3600000, [], 2, 0.01, "BTCUSDT") for i in range(12)]
        predictions = [[0.10, 0.10, 0.80] for _ in samples]
        result = evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20, min_confidence=0.60)
        self.assertEqual(result["majority_baseline_accuracy"], 1.0)
        self.assertEqual(result["accuracy_lift_vs_baseline"], 0.0)
        self.assertEqual(result["class_precision"]["UP"], 1.0)
        self.assertEqual(result["signal_coverage"], 1.0)

    def test_holdout_reports_1h_4h_8h_and_24h_signal_outcomes(self):
        samples = [
            (i * 24 * 3600000, [], 2, 0.01, "BTCUSDT",
             {"1h": 0.01, "4h": 0.02, "8h": 0.03, "24h": 0.04})
            for i in range(12)
        ]
        predictions = [[0.10, 0.10, 0.80] for _ in samples]
        result = evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20, min_confidence=0.60)
        self.assertEqual(set(result["horizon_backtests"]), {"1h", "4h", "8h", "24h"})
        self.assertEqual(result["horizon_backtests"]["24h"]["trades"], 12)
        self.assertGreater(result["horizon_backtests"]["24h"]["net_return_pct"], 0)

    def test_evaluation_rejects_mismatched_prediction_count(self):
        with self.assertRaises(ValueError):
            evaluate_predictions([(0, [], 2, 0.01)], [], 0.20, 0.60)

    def test_evaluation_rejects_malformed_probability_vectors(self):
        samples = [(0, [], 2, 0.01)]
        with self.assertRaises(ValueError):
            evaluate_predictions(samples, [[0.1, 0.9]], 0.20, 0.60)

    def test_dataset_audit_reports_symbols_time_span_and_split_balance(self):
        samples = [
            (0, [], 0, -0.01, "BTCUSDT"),
            (3600000, [], 1, 0.0, "ETHUSDT"),
            (7200000, [], 2, 0.01, "BTCUSDT"),
        ]
        audit = summarize_dataset(samples, {"train": samples[:2], "test": samples[2:]})
        self.assertEqual(audit["samples"], 3)
        self.assertEqual(audit["symbols_count"], 2)
        self.assertEqual(audit["time_span_hours"], 2.0)
        self.assertEqual(audit["classes"], {"DOWN": 1, "SIDEWAYS": 1, "UP": 1})
        self.assertEqual(audit["splits"]["test"]["class_counts"]["UP"], 1)


if __name__ == "__main__":
    unittest.main()
