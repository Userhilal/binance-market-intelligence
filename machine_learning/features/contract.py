"""The single contract of 21 market variables: batch, streaming and both ML branches.

This module has no Spark dependency, so that Windows tools and tests can use it.
"""
WINDOWS = (5, 15, 60)
FEATURES = [
    "simple_return_1m", "log_return_1m", "abs_log_return", "volume_change_1m", "trades_change_1m",
    "taker_buy_ratio", "hour_utc", "hour_sin", "hour_cos",
    *(f"{name}_{minutes}m" for minutes in WINDOWS
      for name in ("volatility", "return_zscore", "volume_zscore", "trades_zscore")),
]
# Heavy-tailed inputs are compressed for the distance-based anomaly models only.
SIGNED_LOG_FEATURES = {name for name in FEATURES if "zscore" in name} | {"volume_change_1m", "trades_change_1m"}
ML_FEATURES = [f"ml__{name}" for name in FEATURES]

# Over 5 or 15 minutes the price can stay still, which makes the standard deviation
# zero or nearly so. Dividing by at least this floor (low_std_floor_decimal in
# config/anomaly_detection.json) keeps these two Z-scores defined and bounded. The
# 60-minute score feeds the rule baseline and never meets a zero deviation.
LOW_STD_FLOOR = 1e-6
FLOORED_RETURN_WINDOWS = (5, 15)
# 60 previous returns need 61 previous candles.
WARMUP_MINUTES = max(WINDOWS) + 1
