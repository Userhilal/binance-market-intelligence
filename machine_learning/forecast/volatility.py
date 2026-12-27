"""Prediction clock and five-minute outcomes, on top of the 21 shared variables."""
from pyspark.sql import Window, functions as F

from machine_learning.features.contract import FEATURES
from machine_learning.features.market_features import add_market_features, finite
from machine_learning.forecast.contract import HORIZON


def add_clock(rows):
    # A candle timestamp denotes its open. Both the input and final target
    # candle are available one minute after their respective open times.
    return (rows.withColumn("decision_time", F.col("open_time") + F.expr("INTERVAL 1 MINUTE"))
            .withColumn("target_end_time", F.col("open_time") + F.expr(f"INTERVAL {HORIZON} MINUTES"))
            .withColumn("outcome_due_at", F.col("target_end_time") + F.expr("INTERVAL 1 MINUTE")))


def add_labels(rows):
    """Add the observed outcome, only when all five future minutes are really present."""
    order = Window.partitionBy("symbol").orderBy("open_time")
    forward = order.rowsBetween(1, HORIZON)
    complete = ((F.lead("open_time", HORIZON).over(order) == F.col("target_end_time"))
                & (F.count("log_return_1m").over(forward) == HORIZON))
    # Subtract first using the exchange price precision so both signs
    # of an exact one-percent move meet the inclusive boundary.
    price = F.col("close").cast("decimal(20,8)")
    change = F.abs(F.lead(price, HORIZON).over(order) - price) / price
    squared = F.pow("log_return_1m", F.lit(2))
    return (rows.withColumn("future_rv_5m", F.when(complete, F.sqrt(F.sum(squared).over(forward))))
            .withColumn("future_abs_return_5m", F.when(complete, change.cast("double")))
            # Recent volatility is only the simple baseline compared with the model.
            .withColumn("past_rv_5m", F.sqrt(F.sum(squared).over(order.rowsBetween(1 - HORIZON, 0)))))


def add_features(candles, *, labels=False):
    rows = add_clock(add_market_features(candles))
    return add_labels(rows) if labels else rows


def valid_features(frame):
    return frame.filter(finite(FEATURES))
