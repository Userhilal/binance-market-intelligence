"""Shared feature contract for the real-time Phase 6 scorer.

The order and transforms must remain identical to Phase 4/5.
"""
from __future__ import annotations

import math
from typing import Mapping

BASE_FEATURES = [
    "log_return_1m",
    "abs_log_return",
    "volume_change_1m",
    "trades_change_1m",
    "taker_buy_ratio",
    "hour_sin",
    "hour_cos",
    "volatility_5m",
    "volatility_15m",
    "volatility_60m",
    "return_zscore_60m",
    "volume_zscore_5m",
    "volume_zscore_15m",
    "volume_zscore_60m",
    "trades_zscore_5m",
    "trades_zscore_15m",
    "trades_zscore_60m",
]
ML_FEATURES = [f"ml__{name}" for name in BASE_FEATURES]
SIGNED_LOG_FEATURES = {
    "volume_change_1m",
    "trades_change_1m",
    "return_zscore_60m",
    "volume_zscore_5m",
    "volume_zscore_15m",
    "volume_zscore_60m",
    "trades_zscore_5m",
    "trades_zscore_15m",
    "trades_zscore_60m",
}
WINDOWS = (5, 15, 60)
SUPPORTED_SYMBOLS = ("BTCUSDT", "ETHUSDT")


def signed_log1p(value: float) -> float:
    """Match Phase 4's sign(x) * log1p(abs(x)) transformation."""
    return math.copysign(math.log1p(abs(float(value))), float(value))


def transform_model_row(row: Mapping[str, float]) -> list[float]:
    """Return the exact Phase 5 model input vector in its trained order."""
    transformed: list[float] = []
    for name in BASE_FEATURES:
        value = float(row[name])
        if not math.isfinite(value):
            raise ValueError(f"Non-finite model feature: {name}")
        if name in SIGNED_LOG_FEATURES:
            value = signed_log1p(value)
        transformed.append(value)
    return transformed


def combine_alerts(rule_alert: int, iforest_alert: int, kmeans_alert: int) -> tuple[bool, str, str]:
    """Build an explainable union alert; this is not a calibrated probability."""
    sources = []
    if int(rule_alert):
        sources.append("RULE")
    if int(iforest_alert):
        sources.append("ISOLATION_FOREST")
    if int(kmeans_alert):
        sources.append("KMEANS")
    if not sources:
        return False, "", "NONE"
    high = bool(rule_alert) or (bool(iforest_alert) and bool(kmeans_alert))
    return True, " | ".join(sources), "HIGH" if high else "MEDIUM"
