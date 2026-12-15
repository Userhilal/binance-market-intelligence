"""Shared forecast contract, also usable by offline verification without Spark."""

HORIZON = 5
DEFAULT_TARGET = "realized-p90"
RETURN_TARGET = "return-1pct"
RETURN_THRESHOLD = 0.01
TARGETS = {
    DEFAULT_TARGET: "sqrt(sum squared returns at t+1 through t+5)",
    RETURN_TARGET: "abs(close[t+5] / close[t] - 1) >= 0.01",
}


def classify_target(kind, future_rv, future_abs_return, threshold):
    """Apply the same boundary comparison to Spark columns or scalar observations."""
    if kind == DEFAULT_TARGET:
        return future_rv > threshold
    if kind == RETURN_TARGET:
        return future_abs_return >= threshold
    raise ValueError(f"Unsupported target: {kind}")


def classification_metrics(counts):
    rows, positives, tp, fp, fn = (counts[k] for k in ("rows", "positives", "tp", "fp", "fn"))
    if not rows or positives != tp + fn or rows < tp + fp + fn:
        raise ValueError("Inconsistent classification counts.")
    return counts | {
        "tn": rows - tp - fp - fn,
        "accuracy": (rows - fp - fn) / rows,
        "prevalence": positives / rows,
        "precision": tp / (tp + fp) if tp + fp else None,
        "recall": tp / (tp + fn) if tp + fn else None,
        "f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else None,
    }
