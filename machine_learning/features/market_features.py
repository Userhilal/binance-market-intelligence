"""Spark calculation of the 21 variables, shared by the batch and streaming paths."""
import math
from functools import reduce
from operator import and_

from pyspark.sql import Window, functions as F

from machine_learning.features.contract import (
    FEATURES, FLOORED_RETURN_WINDOWS, LOW_STD_FLOOR, SIGNED_LOG_FEATURES, WINDOWS,
)


def add_market_features(candles):
    """Add the 21 variables to one-minute candles, using past and current minutes only.

    A value is null unless every minute it needs was really observed: a gap is
    never bridged. Rolling windows end just before the current candle.
    """
    order = Window.partitionBy("symbol").orderBy("open_time")
    rows = candles
    for name in ("open_time", "close", "base_volume", "trade_count"):
        rows = rows.withColumn(f"_previous_{name}", F.lag(name).over(order))
    adjacent = F.coalesce(
        F.col("open_time").cast("long") - F.col("_previous_open_time").cast("long") == 60, F.lit(False))

    def ratio(name):
        previous = F.col(f"_previous_{name}")
        return F.when(F.col("_adjacent") & (previous > 0), F.col(name) / previous)

    angle = F.lit(2.0 * math.pi) * F.col("hour_utc") / F.lit(24.0)
    rows = (rows.withColumn("_adjacent", adjacent)
            .withColumn("simple_return_1m", ratio("close") - 1.0)
            .withColumn("log_return_1m", F.log(ratio("close")))
            .withColumn("abs_log_return", F.abs("log_return_1m"))
            .withColumn("volume_change_1m", ratio("base_volume") - 1.0)
            .withColumn("trades_change_1m", ratio("trade_count") - 1.0)
            .withColumn("taker_buy_ratio", F.when(
                F.col("base_volume") > 0, F.col("taker_buy_base_asset_volume") / F.col("base_volume")))
            .withColumn("hour_utc", F.hour("open_time"))
            .withColumn("hour_sin", F.sin(angle))
            .withColumn("hour_cos", F.cos(angle)))

    epoch = F.col("open_time").cast("long")
    for minutes in WINDOWS:
        past = order.rowsBetween(-minutes, -1)
        # The first candle of the window must be exactly `minutes` old.
        complete = F.col("_adjacent") & (epoch - F.min(epoch).over(past) == minutes * 60) & (
            F.count(F.lit(1)).over(past) == minutes)
        spread = F.stddev_samp("log_return_1m").over(past)
        known = complete & (F.count("log_return_1m").over(past) == minutes)
        divisor = F.greatest(spread, F.lit(LOW_STD_FLOOR)) if minutes in FLOORED_RETURN_WINDOWS else spread
        rows = (rows.withColumn(f"volatility_{minutes}m", F.when(known, spread))
                .withColumn(f"return_zscore_{minutes}m", F.when(
                    known & (divisor > 0),
                    (F.col("log_return_1m") - F.avg("log_return_1m").over(past)) / divisor)))
        for source, name in (("base_volume", "volume"), ("trade_count", "trades")):
            deviation = F.stddev_samp(source).over(past)
            rows = rows.withColumn(f"{name}_zscore_{minutes}m", F.when(
                complete & (deviation > 0), (F.col(source) - F.avg(source).over(past)) / deviation))
    return rows.drop("_adjacent", *(c for c in rows.columns if c.startswith("_previous_")))


def finite(names):
    """Condition: every named column holds a real, finite number."""
    checks = []
    for name in names:
        value = F.col(name).cast("double")
        checks.append(value.isNotNull() & ~F.isnan(value) & ~value.isin(float("inf"), float("-inf")))
    return reduce(and_, checks)


def add_model_inputs(rows):
    """Add the ml__ columns read by Isolation Forest and MiniBatch K-Means."""
    for name in FEATURES:
        value = F.col(name).cast("double")
        rows = rows.withColumn(f"ml__{name}", F.signum(value) * F.log1p(F.abs(value))
                               if name in SIGNED_LOG_FEATURES else value)
    return rows


def add_rule_alert(rows, threshold, extreme_threshold):
    """Z-score detector: two signal families, or one extreme 60-minute price move."""
    price = F.abs("return_zscore_60m")
    return (rows.withColumn("rule_price_signal", (price >= threshold).cast("int"))
            .withColumn("rule_volume_signal", (F.greatest(
                "volume_zscore_15m", "volume_zscore_60m") >= threshold).cast("int"))
            .withColumn("rule_activity_signal", (F.greatest(
                "trades_zscore_15m", "trades_zscore_60m") >= threshold).cast("int"))
            .withColumn("rule_score", F.col("rule_price_signal") + F.col("rule_volume_signal")
                        + F.col("rule_activity_signal"))
            .withColumn("rule_alert", ((F.col("rule_score") >= 2) | (price >= extreme_threshold)).cast("int")))
