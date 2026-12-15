"""Shared, dependency-light anomaly policy helpers."""

from __future__ import annotations

import math


def signed_log1p(value: float) -> float:
    """Compress heavy tails while preserving the sign."""
    value = float(value)
    return math.copysign(math.log1p(abs(value)), value)


def rule_signals(
    return_zscore_60m: float | None,
    volume_zscore_15m: float | None,
    volume_zscore_60m: float | None,
    trades_zscore_15m: float | None,
    trades_zscore_60m: float | None,
    threshold: float = 4.0,
    extreme_price_threshold: float = 8.0,
) -> tuple[int, int, int, int]:
    """Return price, volume, activity, composite rule signals.

    The 5-minute return Z-score is deliberately not used: event inspection
    found extremely small short-window return standard deviations.
    """
    def finite_abs(value: float | None) -> float:
        if value is None:
            return 0.0
        number = float(value)
        return abs(number) if math.isfinite(number) else 0.0

    def finite_positive(value: float | None) -> float:
        if value is None:
            return 0.0
        number = float(value)
        return number if math.isfinite(number) else 0.0

    price_strength = finite_abs(return_zscore_60m)
    volume_strength = max(
        finite_positive(volume_zscore_15m),
        finite_positive(volume_zscore_60m),
    )
    activity_strength = max(
        finite_positive(trades_zscore_15m),
        finite_positive(trades_zscore_60m),
    )

    price = int(price_strength >= threshold)
    volume = int(volume_strength >= threshold)
    activity = int(activity_strength >= threshold)
    composite = int(
        (price + volume + activity >= 2)
        or price_strength >= extreme_price_threshold
    )
    return price, volume, activity, composite


def temporal_split(
    timestamp_us: int,
    minimum_us: int,
    maximum_us: int,
    train_fraction: float = 0.70,
    validation_fraction: float = 0.15,
) -> str:
    """Assign a timestamp to chronological train/validation/test periods."""
    if not 0 < train_fraction < 1:
        raise ValueError("train_fraction must be between 0 and 1")
    if not 0 < validation_fraction < 1:
        raise ValueError("validation_fraction must be between 0 and 1")
    if train_fraction + validation_fraction >= 1:
        raise ValueError("train + validation fractions must be < 1")

    duration = maximum_us - minimum_us + 60_000_000
    train_cut = minimum_us + int(duration * train_fraction)
    validation_cut = minimum_us + int(
        duration * (train_fraction + validation_fraction)
    )

    if timestamp_us < train_cut:
        return "train"
    if timestamp_us < validation_cut:
        return "validation"
    return "test"
