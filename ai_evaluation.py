"""Cost-aware evaluation helpers for chronological LightGBM holdout tests."""
import math

def summarize_dataset(samples, splits=None):
    """Return a compact, reproducible audit of the samples used for model training."""
    rows = list(samples or [])
    timestamps = [int(row[0]) for row in rows if len(row) > 0]
    symbols = sorted({str(row[4]) for row in rows if len(row) > 4 and row[4]})

    def describe(part):
        counts = {"DOWN": 0, "SIDEWAYS": 0, "UP": 0}
        part = list(part or [])
        for row in part:
            if len(row) > 2:
                label = int(row[2])
                if label in (0, 1, 2):
                    counts[("DOWN", "SIDEWAYS", "UP")[label]] += 1
        return {"samples": len(part), "class_counts": counts}

    result = {
        "samples": len(rows),
        "symbols_count": len(symbols),
        "symbols": symbols[:20],
        "timestamp_start_ms": min(timestamps) if timestamps else None,
        "timestamp_end_ms": max(timestamps) if timestamps else None,
        "time_span_hours": round((max(timestamps) - min(timestamps)) / 3_600_000, 1) if len(timestamps) > 1 else 0.0,
        "classes": describe(rows)["class_counts"],
    }
    if splits:
        result["splits"] = {name: describe(part) for name, part in splits.items()}
    return result


def _backtest_for_horizon(samples, predictions, round_trip_cost_pct, min_confidence, min_up_margin, horizon_name, horizon_bars):
    equity = peak = 1.0
    max_drawdown = total_cost = gross_profit = gross_loss = 0.0
    returns = []
    next_available_by_symbol = {}
    for sample, probabilities in zip(samples, predictions):
        if len(sample) < 4:
            continue
        symbol = str(sample[4]) if len(sample) > 4 else "__single__"
        timestamp = int(sample[0])
        if timestamp < next_available_by_symbol.get(symbol, 0):
            continue
        up, down, sideways = float(probabilities[2]), float(probabilities[0]), float(probabilities[1])
        if up < min_confidence or up - max(down, sideways) < min_up_margin:
            continue
        if horizon_name == "1h":
            forward_return = float(sample[3])
        else:
            horizon_returns = sample[5] if len(sample) > 5 and isinstance(sample[5], dict) else {}
            if horizon_name not in horizon_returns:
                continue
            forward_return = float(horizon_returns[horizon_name])
        net = forward_return * 100.0 - float(round_trip_cost_pct)
        if not math.isfinite(net):
            continue
        returns.append(net)
        next_available_by_symbol[symbol] = timestamp + horizon_bars * 15 * 60 * 1000
        total_cost += float(round_trip_cost_pct)
        gross_profit += max(0.0, net)
        gross_loss += max(0.0, -net)
        equity *= max(0.0, 1.0 + net / 100.0)
        peak = max(peak, equity)
        if peak:
            max_drawdown = max(max_drawdown, (peak - equity) / peak * 100.0)
    count = len(returns)
    net_return = (equity - 1.0) * 100.0
    profit_factor = gross_profit / gross_loss if gross_loss else (99.0 if gross_profit else None)
    win_rate = sum(value > 0 for value in returns) / count if count else 0.0
    qualified = count >= 10 and net_return > 0 and profit_factor is not None and profit_factor >= 1.05 and max_drawdown <= 20.0
    return {
        "trades": count, "win_rate": round(win_rate, 4), "net_return_pct": round(net_return, 3),
        "max_drawdown_pct": round(max_drawdown, 3),
        "profit_factor": round(profit_factor, 3) if profit_factor is not None else None,
        "estimated_cost_pct_total": round(total_cost, 3),
        "round_trip_cost_pct_per_trade": round(float(round_trip_cost_pct), 3),
        "min_up_probability": round(float(min_confidence), 3),
        "min_up_margin": round(float(min_up_margin), 3), "qualified": bool(qualified),
    }


def evaluate_predictions(samples, predictions, round_trip_cost_pct=0.20, min_confidence=0.60, min_up_margin=0.25):
    if len(samples) != len(predictions):
        raise ValueError("Örnek ve tahmin sayıları eşleşmeli")
    for values in predictions:
        if len(values) != 3:
            raise ValueError("Her tahmin DOWN, SIDEWAYS ve UP için üç olasılık içermeli")
        probabilities = [float(value) for value in values]
        if (not all(math.isfinite(value) and 0.0 <= value <= 1.0 for value in probabilities)
                or abs(sum(probabilities) - 1.0) > 0.05):
            raise ValueError("Model olasılıkları geçersiz veya normalize değil")
    actual = [int(row[2]) for row in samples]
    predicted = [max(range(3), key=lambda i: values[i]) for values in predictions]
    accuracy = sum(a == p for a, p in zip(actual, predicted)) / max(1, len(actual))
    confusion = {str(i): {str(j): 0 for j in range(3)} for i in range(3)}
    for a, p in zip(actual, predicted):
        confusion[str(a)][str(p)] += 1
    f1_values, recalls, precisions = [], [], []
    for label in range(3):
        tp = confusion[str(label)][str(label)]
        support = sum(confusion[str(label)].values())
        predicted_count = sum(confusion[str(i)][str(label)] for i in range(3))
        precision = tp / predicted_count if predicted_count else 0.0
        recall = tp / support if support else 0.0
        recalls.append(recall)
        precisions.append(precision)
        f1_values.append(2 * precision * recall / (precision + recall) if precision + recall else 0.0)
    majority_count = max((actual.count(label) for label in range(3)), default=0)
    baseline_accuracy = majority_count / max(1, len(actual))
    horizon_specs = (("1h", 4), ("4h", 16), ("8h", 32), ("24h", 96))
    horizon_backtests = {
        name: _backtest_for_horizon(samples, predictions, round_trip_cost_pct, min_confidence,
                                    min_up_margin, name, bars)
        for name, bars in horizon_specs
    }
    backtest = horizon_backtests["1h"]
    return {
        "test_accuracy": round(accuracy, 4),
        "macro_f1": round(sum(f1_values) / 3.0, 4),
        "majority_baseline_accuracy": round(baseline_accuracy, 4),
        "accuracy_lift_vs_baseline": round(accuracy - baseline_accuracy, 4),
        "class_precision": {("DOWN", "SIDEWAYS", "UP")[i]: round(precisions[i], 4) for i in range(3)},
        "signal_coverage": round(backtest["trades"] / max(1, len(samples)), 4),
        "class_recall": {("DOWN", "SIDEWAYS", "UP")[i]: round(recalls[i], 4) for i in range(3)},
        "confusion_matrix": confusion,
        "backtest": backtest,
        "horizon_backtests": horizon_backtests,
    }
