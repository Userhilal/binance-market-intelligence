"""Shared forecast contract, also usable by offline verification without Spark."""
from machine_learning.common.metrics import classification_metrics  # noqa: F401 (re-exported)

HORIZON = 5
REALIZED_TARGET = "realized-p90"  # earlier study, kept for its archived evidence
RETURN_TARGET = "return-1pct"  # reference architecture
DEFAULT_TARGET = RETURN_TARGET
RETURN_THRESHOLD = 0.01
TARGETS = {
    REALIZED_TARGET: "sqrt(sum squared returns at t+1 through t+5)",
    RETURN_TARGET: "abs(close[t+5] / close[t] - 1) >= 0.01",
}


def classify_target(kind, future_rv, future_abs_return, threshold):
    """Apply the same boundary comparison to Spark columns or scalar observations."""
    if kind == REALIZED_TARGET:
        return future_rv > threshold
    if kind == RETURN_TARGET:
        return future_abs_return >= threshold
    raise ValueError(f"Unsupported target: {kind}")
