"""Causal minute inputs and forward five-minute realized volatility labels."""
from pyspark.sql import Window, functions as F

from machine_learning.forecast.contract import HORIZON
FEATURES = ["log_return", "abs_return", "past_rv_5m", "past_rv_15m", "past_rv_60m",
            "volume_change", "trade_count_change", "taker_buy_ratio", "hour_sin", "hour_cos"]


def add_features(candles, *, labels=False):
    order = Window.partitionBy("symbol").orderBy("open_time")
    rows = (candles.withColumn("_epoch", F.col("open_time").cast("long"))
        .withColumn("_previous_epoch", F.lag("_epoch").over(order))
        .withColumn("_previous_close", F.lag("close").over(order))
        .withColumn("_previous_volume", F.lag("base_volume").over(order))
        .withColumn("_previous_trades", F.lag("trade_count").over(order)))
    adjacent = F.col("_epoch") - F.col("_previous_epoch") == 60
    rows = (rows.withColumn("log_return", F.when(adjacent & (F.col("_previous_close") > 0),
                    F.log(F.col("close") / F.col("_previous_close"))))
        .withColumn("abs_return", F.abs("log_return"))
        .withColumn("_ret_sq", F.pow("log_return", 2))
        .withColumn("volume_change", F.when(adjacent & (F.col("_previous_volume") > 0),
                    F.log1p("base_volume") - F.log1p("_previous_volume")))
        .withColumn("trade_count_change", F.when(adjacent & (F.col("_previous_trades") > 0),
                    F.log1p("trade_count") - F.log1p("_previous_trades")))
        .withColumn("_hour_angle", F.hour("open_time") * F.lit(6.283185307179586 / 24.0))
        .withColumn("hour_sin", F.sin("_hour_angle"))
        .withColumn("hour_cos", F.cos("_hour_angle")))
    for width in (5, 15, 60):
        window = order.rowsBetween(1-width, 0)
        rows = rows.withColumn(f"past_rv_{width}m", F.when(F.count("_ret_sq").over(window) == width,
                                                         F.sqrt(F.sum("_ret_sq").over(window))))
    # A candle timestamp denotes its open. Both the input and final target
    # candle are available one minute after their respective open times.
    rows = (rows.withColumn("decision_time", F.col("open_time") + F.expr("INTERVAL 1 MINUTE"))
            .withColumn("target_end_time", F.col("open_time") + F.expr(f"INTERVAL {HORIZON} MINUTES"))
            .withColumn("outcome_due_at", F.col("target_end_time") + F.expr("INTERVAL 1 MINUTE")))
    if labels:
        forward = order.rowsBetween(1, HORIZON)
        complete = ((F.lead("open_time", HORIZON).over(order) == F.col("target_end_time"))
                    & (F.count("_ret_sq").over(forward) == HORIZON))
        # Subtract first using the exchange price precision so both signs
        # of an exact one-percent move meet the inclusive boundary.
        price = F.col("close").cast("decimal(20,8)")
        change = F.abs(F.lead(price, HORIZON).over(order) - price) / price
        rows = (rows.withColumn("future_rv_5m", F.when(complete, F.sqrt(F.sum("_ret_sq").over(forward))))
                .withColumn("future_abs_return_5m", F.when(complete, change.cast("double"))))
    return rows.drop(*(name for name in rows.columns if name.startswith("_")))


def valid_features(frame):
    valid = F.lit(True)
    for name in FEATURES:
        valid = valid & F.col(name).isNotNull() & ~F.isnan(name) & ~F.col(name).isin(float("inf"), float("-inf"))
    return frame.filter(valid)
