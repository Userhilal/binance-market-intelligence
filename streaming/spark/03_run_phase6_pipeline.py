#!/usr/bin/env python3
"""Run the complete Phase 6 Binance stream: Kafka -> Bronze -> Silver -> Gold + ML alerts.

This is a continuous Structured Streaming application. Each closed minute gets the
21 variables of the shared contract, then goes through two independent branches:
anomaly detection (Isolation Forest, MiniBatch K-Means, Z-score rule) and the Spark
MLlib classification of the five-minute risk. No synthetic events are generated.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import sys
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import joblib
import numpy as np
from delta.tables import DeltaTable
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from streaming.common.phase6_contract import (  # noqa: E402
    BASE_FEATURES,
    ML_FEATURES,
    SUPPORTED_SYMBOLS,
)
from machine_learning.features.market_features import (  # noqa: E402
    add_market_features, add_model_inputs, add_rule_alert, finite,
)
from machine_learning.forecast.volatility import add_clock  # noqa: E402
from streaming.common.trade_event import LIVE_SOURCES  # noqa: E402

LOG = logging.getLogger("binance_phase6_pipeline")

BRONZE_SCHEMA = StructType([
    StructField("kafka_key", StringType(), True),
    StructField("raw_message", StringType(), True),
    StructField("kafka_topic", StringType(), True),
    StructField("kafka_partition", IntegerType(), True),
    StructField("kafka_offset", LongType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("schema_version", IntegerType(), True),
    StructField("source", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("trade_id", LongType(), True),
    StructField("event_time_ms", LongType(), True),
    StructField("trade_time_ms", LongType(), True),
    StructField("price", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("quote_quantity", StringType(), True),
    StructField("buyer_maker", BooleanType(), True),
    StructField("stream", StringType(), True),
    StructField("received_at_utc", StringType(), True),
    StructField("is_valid_trade", BooleanType(), True),
    StructField("parse_status", StringType(), True),
    StructField("trade_timestamp_utc", TimestampType(), True),
    StructField("ingested_at_utc", TimestampType(), True),
])

SILVER_SCHEMA = StructType(
    list(BRONZE_SCHEMA.fields)
    + [
        StructField("price_decimal", DecimalType(38, 18), True),
        StructField("quantity_decimal", DecimalType(38, 18), True),
        StructField("quote_quantity_decimal", DecimalType(38, 18), True),
        StructField("taker_side", StringType(), True),
        StructField("silver_processed_at_utc", TimestampType(), True),
    ]
)

CANDLE_SCHEMA = StructType([
    StructField("symbol", StringType(), False),
    StructField("open_time", TimestampType(), False),
    StructField("close_time", TimestampType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), False),
    StructField("base_volume", DoubleType(), True),
    StructField("quote_volume", DoubleType(), True),
    StructField("trade_count", LongType(), True),
    StructField("taker_buy_base_asset_volume", DoubleType(), True),
    StructField("taker_buy_ratio", DoubleType(), True),
    StructField("vwap", DoubleType(), True),
    StructField("data_origin", StringType(), False),
    StructField("updated_at_utc", TimestampType(), True),
])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bootstrap-servers", default="kafka:19092")
    parser.add_argument("--input-topic", default="binance.trades.realtime.v1")
    parser.add_argument("--alert-topic", default="binance.anomalies.realtime.v1")
    parser.add_argument("--bronze-path", required=True)
    parser.add_argument("--bronze-checkpoint", required=True)
    parser.add_argument("--silver-path", required=True)
    parser.add_argument("--silver-checkpoint", required=True)
    parser.add_argument("--gold-candles-path", required=True)
    parser.add_argument("--gold-scores-path", required=True)
    parser.add_argument("--gold-alerts-path", required=True)
    parser.add_argument("--gold-checkpoint", required=True)
    parser.add_argument("--gold-features-path", default="", help="Optional table of the 21 live variables")
    parser.add_argument("--gold-predictions-path", default="", help="Append-only ledger of risk forecasts")
    parser.add_argument("--forecast-model-path", default="", help="Spark MLlib risk classifier")
    parser.add_argument("--forecast-metrics", default="", help="Training report of that classifier")
    parser.add_argument("--config", default=str(ROOT / "config" / "anomaly_detection.json"))
    parser.add_argument("--model-dir", default=str(ROOT / "models" / "anomaly_detection"))
    parser.add_argument("--historical-feature-path", default="")
    parser.add_argument("--bootstrap-minutes", type=int, default=120)
    parser.add_argument("--bootstrap-max-age-hours", type=int, default=1)
    parser.add_argument("--watermark-delay", default="2 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--health-file", type=Path, help="Optional atomic live status for Prometheus")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=0)
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--data-origin", choices=("live_stream", "historical_replay"), default="live_stream",
                        help="Label this isolated run; archived trades are not live observations.")
    parser.add_argument("--available-now", action="store_true",
                        help="Drain the retained input through Bronze, Silver and Gold in sequence, then exit.")
    return parser.parse_args()


def _resolve_project_path(value: str) -> str:
    path = Path(value)
    return str(path if path.is_absolute() else ROOT / path)


def _load_project_config(path: str) -> dict[str, Any]:
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Required Phase 4/5 config not found: {config_path}")
    with config_path.open(encoding="utf-8") as handle:
        config = json.load(handle)
    required = ("symbols", "rule_zscore_threshold", "extreme_price_zscore_threshold", "low_std_floor_decimal")
    missing = [key for key in required if key not in config]
    if missing:
        raise ValueError(f"Config is missing required Phase 4/5 keys: {missing}")
    if set(config["symbols"]) != set(SUPPORTED_SYMBOLS):
        raise ValueError(f"Config symbols must be exactly {list(SUPPORTED_SYMBOLS)}")
    return config


def _ensure_delta_table(spark: SparkSession, path: str, schema: StructType) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        LOG.info("Creating empty Delta table: %s", path)
        spark.createDataFrame([], schema).write.format("delta").mode("overwrite").save(path)


def _upsert_delta(spark: SparkSession, df: DataFrame, path: str, keys: tuple[str, ...],
                  span: tuple[str, str] | None = None, insert_only: bool = False) -> None:
    """MERGE by key. span bounds open_time (UTC text) so Delta can skip older files."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    if span:
        condition += f" AND t.open_time BETWEEN TIMESTAMP '{span[0]}' AND TIMESTAMP '{span[1]}'"
    merge = (DeltaTable.forPath(spark, path).alias("t")
             .merge(df.alias("s"), condition)
             .withSchemaEvolution())
    ((merge if insert_only else merge.whenMatchedUpdateAll())
        .whenNotMatchedInsertAll()
        .execute())


def _load_models(model_dir: str, symbols: Iterable[str]) -> dict[str, dict[str, Any]]:
    bundles: dict[str, dict[str, Any]] = {}
    for symbol in symbols:
        path = Path(model_dir) / f"{symbol.lower()}_anomaly_models.joblib"
        if not path.is_file():
            raise FileNotFoundError(
                f"Missing Phase 5 model artifact: {path}. Run Phase 5 before Phase 6 ML scoring."
            )
        bundle = joblib.load(path)
        if bundle.get("symbol") != symbol:
            raise ValueError(f"Model symbol mismatch in {path}")
        if list(bundle.get("feature_columns", [])) != ML_FEATURES:
            raise ValueError(
                f"Model feature contract mismatch in {path}. Expected the 21 shared variables."
            )
        for key in ("scaler", "isolation_forest", "kmeans", "iforest_threshold", "kmeans_threshold", "model_version"):
            if key not in bundle:
                raise ValueError(f"Model bundle {path} is missing {key!r}")
        for key in ("iforest_threshold", "kmeans_threshold"):
            if not math.isfinite(float(bundle[key])):
                raise ValueError(f"Model bundle {path} has non-finite {key!r}")
        bundles[symbol] = bundle
        LOG.info("Loaded Phase 5 model bundle for %s from %s", symbol, path)
    return bundles


def _bootstrap_candles(
    spark: SparkSession,
    source_path: str,
    target_path: str,
    max_minutes: int,
    max_age_hours: int,
) -> int:
    """Seed rolling context only from recent, real historical minute data."""
    if not source_path or not DeltaTable.isDeltaTable(spark, source_path):
        LOG.warning("Historical feature Delta unavailable; live scoring will warm up from stream data.")
        return 0

    source = spark.read.format("delta").load(source_path)
    required = {"symbol", "open_time", "open", "high", "low", "close", "base_volume", "trade_count", "taker_buy_ratio"}
    missing = sorted(required - set(source.columns))
    if missing:
        LOG.warning("Historical warm-start skipped; source missing columns: %s", missing)
        return 0

    # Apply the freshness cutoff to the latest closed minute per symbol. Applying
    # it to *every* row would cap a 120-minute seed at 59 rows by default.
    closed = source.filter(F.col("open_time") < F.date_trunc("minute", F.current_timestamp()))
    recent_source = closed.filter(
        F.col("open_time") >= F.current_timestamp() - F.expr(f"INTERVAL {int(max_age_hours)} HOURS"))
    fresh_symbols = {row["symbol"] for row in recent_source.select("symbol").distinct().collect()
                     if row["symbol"] in SUPPORTED_SYMBOLS}
    if not fresh_symbols:
        LOG.warning(
            "Historical warm-start skipped; no source candle is newer than %d hours.",
            max_age_hours,
        )
        return 0

    order = Window.partitionBy("symbol").orderBy(F.col("open_time").desc())
    recent = (closed
        .filter(F.col("symbol").isin(*fresh_symbols))
        .withColumn("_rn", F.row_number().over(order))
        .filter(F.col("_rn") <= int(max_minutes))
        .drop("_rn"))

    def col_or(name: str, fallback: DataFrame | Any) -> Any:
        return F.col(name).cast("double") if name in recent.columns else fallback

    close = F.col("close").cast("double")
    base_volume = F.col("base_volume").cast("double")
    quote_volume = col_or("quote_volume", F.lit(None).cast("double"))
    taker_ratio = F.col("taker_buy_ratio").cast("double")
    candles = recent.select(
        F.col("symbol"),
        F.col("open_time").cast("timestamp").alias("open_time"),
        (F.col("open_time").cast("timestamp") + F.expr("INTERVAL 1 MINUTE")).alias("close_time"),
        F.col("open").cast("double").alias("open"),
        F.col("high").cast("double").alias("high"),
        F.col("low").cast("double").alias("low"),
        close.alias("close"),
        base_volume.alias("base_volume"),
        quote_volume.alias("quote_volume"),
        F.col("trade_count").cast("long").alias("trade_count"),
        (base_volume * taker_ratio).alias("taker_buy_base_asset_volume"),
        taker_ratio.alias("taker_buy_ratio"),
        F.when(base_volume > 0, quote_volume / base_volume).alias("vwap"),
        F.lit("historical_bootstrap").alias("data_origin"),
        F.current_timestamp().alias("updated_at_utc"),
    ).filter(
        F.col("open_time").isNotNull()
        & F.col("open").isNotNull()
        & F.col("high").isNotNull()
        & F.col("low").isNotNull()
        & F.col("close").isNotNull()
        & F.col("base_volume").isNotNull()
        & F.col("trade_count").isNotNull()
        & F.col("taker_buy_ratio").isNotNull()
    )

    existing_keys = (spark.read.format("delta").load(target_path)
        .select("symbol", "open_time")
        .dropDuplicates(["symbol", "open_time"]))
    seed_rows = candles.join(existing_keys, on=["symbol", "open_time"], how="left_anti")
    rows = seed_rows.count()
    if rows:
        # Historical context is insert-only: never overwrite a live candle
        # already persisted by the streaming aggregation.
        seed_rows.write.format("delta").mode("append").save(target_path)
        LOG.info("Historical rolling-context rows inserted into Gold candles: %d", rows)
    else:
        LOG.info("No new historical warm-start rows to insert.")
    return rows


def _settle(df: DataFrame) -> DataFrame:
    """Compute a small result once, so that each table written from it does not replan its history."""
    return df.coalesce(1).localCheckpoint()


def _build_bronze_stream(spark: SparkSession, args: argparse.Namespace) -> DataFrame:
    source = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap_servers)
        .option("subscribe", args.input_topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "true"))
    if args.max_offsets_per_trigger > 0:
        source = source.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)

    raw = source.load().select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_message"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    return _validate_trades(raw, args.data_origin)


def _validate_trades(raw: DataFrame, data_origin: str) -> DataFrame:
    fields = BRONZE_SCHEMA.names
    trade_schema = StructType(BRONZE_SCHEMA.fields[fields.index("schema_version"):fields.index("is_valid_trade")]
                              + [StructField("_corrupt_record", StringType(), True)])
    parsed = raw.withColumn("event", F.from_json("raw_message", trade_schema))
    expanded = parsed.select(
        "kafka_key", "raw_message", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
        F.col("event.schema_version").alias("schema_version"),
        F.col("event.source").alias("source"),
        F.col("event.event_type").alias("event_type"),
        F.col("event.symbol").alias("symbol"),
        F.col("event.trade_id").alias("trade_id"),
        F.col("event.event_time_ms").alias("event_time_ms"),
        F.col("event.trade_time_ms").alias("trade_time_ms"),
        F.col("event.price").alias("price"),
        F.col("event.quantity").alias("quantity"),
        F.col("event.quote_quantity").alias("quote_quantity"),
        F.col("event.buyer_maker").alias("buyer_maker"),
        F.col("event.stream").alias("stream"),
        F.col("event.received_at_utc").alias("received_at_utc"),
        (F.col("event").isNull() | F.col("event._corrupt_record").isNotNull()).alias("parse_failed"),
    )
    expected_sources = ["binance_vision_trade_replay"] if data_origin == "historical_replay" else list(LIVE_SOURCES)
    price, quantity, quote = [F.expr(f"try_cast({name} AS DECIMAL(38, 18))")
                              for name in ("price", "quantity", "quote_quantity")]
    expected_quote = price.cast("double") * quantity.cast("double")
    # Check timestamps before timestamp_millis. Invalid long values can overflow
    # the conversion or move the watermark far into the future for both markets.
    latest_ms = F.unix_millis(F.current_timestamp()) + F.lit(60_000)
    time_valid = (F.col("trade_time_ms").between(1, latest_ms)
                  & F.col("event_time_ms").between(1, latest_ms))
    decimal_text = r"^[0-9]{1,20}(\.[0-9]{1,18})?$"
    valid = F.coalesce(
        ~F.col("parse_failed")
        & (F.col("schema_version") == 1)
        & F.col("source").isin(*expected_sources)
        & (F.col("event_type") == "trade")
        & F.col("symbol").isin(*SUPPORTED_SYMBOLS)
        & (F.col("kafka_key") == F.col("symbol"))
        & (F.col("trade_id") >= 0)
        & time_valid
        & F.col("price").rlike(decimal_text)
        & F.col("quantity").rlike(decimal_text)
        & F.col("quote_quantity").rlike(decimal_text)
        & (price > 0) & (quantity > 0) & (quote > 0)
        & (F.abs(quote.cast("double") - expected_quote) <= expected_quote * 1e-12)
        & F.col("buyer_maker").isNotNull(),
        F.lit(False),
    )
    return (expanded
        .withColumn("is_valid_trade", valid.cast("boolean"))
        .withColumn(
            "parse_status",
            F.when(F.col("parse_failed"), F.lit("INVALID_JSON_OR_SCHEMA"))
            .when(valid, F.lit("VALID"))
            .otherwise(F.lit("INVALID_TRADE_FIELDS")),
        )
        .drop("parse_failed")
        .withColumn("trade_timestamp_utc", F.timestamp_millis(F.when(time_valid, F.col("trade_time_ms"))))
        .withColumn("ingested_at_utc", F.current_timestamp()))


def _process_silver_batch(spark: SparkSession, batch: DataFrame, batch_id: int, silver_path: str) -> None:
    totals = batch.agg(F.count("*").alias("total"), F.count_if("is_valid_trade").alias("valid")).first()
    if totals.total > totals.valid:
        # Bronze keeps every message; the rejected ones are also isolated for analysis.
        _upsert_delta(spark, batch.filter(~F.col("is_valid_trade")).withColumn(
            "quarantined_at_utc", F.current_timestamp()), silver_path.rstrip("/") + "_quarantine",
            ("kafka_topic", "kafka_partition", "kafka_offset"), insert_only=True)
    if not totals.valid:
        if totals.total:
            LOG.warning("Silver micro-batch=%d | invalid Bronze rows=%d", batch_id, totals.total)
        return
    ordering = Window.partitionBy("symbol", "trade_id").orderBy("kafka_timestamp", "kafka_partition", "kafka_offset")
    clean = (batch
        .filter(F.col("is_valid_trade") == F.lit(True))
        .withColumn("price_decimal", F.expr("try_cast(price AS DECIMAL(38, 18))"))
        .withColumn("quantity_decimal", F.expr("try_cast(quantity AS DECIMAL(38, 18))"))
        .withColumn("quote_quantity_decimal", F.expr("try_cast(quote_quantity AS DECIMAL(38, 18))"))
        .filter(
            F.col("symbol").isin(*SUPPORTED_SYMBOLS)
            & F.col("trade_id").isNotNull()
            & (F.col("price_decimal") > 0)
            & (F.col("quantity_decimal") > 0)
            & (F.col("quote_quantity_decimal") > 0)
            & F.col("trade_timestamp_utc").isNotNull()
        )
        .withColumn("taker_side", F.when(~F.col("buyer_maker"), F.lit("BUY")).otherwise(F.lit("SELL")))
        .withColumn("silver_processed_at_utc", F.current_timestamp())
        .withColumn("_rank", F.row_number().over(ordering)).filter(F.col("_rank") == 1).drop("_rank"))
    # Silver is append-only because Gold consumes it as a Delta streaming source.
    # A MERGE would create remove/update actions that a downstream Delta stream
    # rejects by default. The anti-join makes foreachBatch retries idempotent.
    # Bound the key lookup by symbol and trade range so Delta can skip old
    # files. A retry must check the same range, including already inserted IDs.
    # Every file mixes both markets, whose ID ranges always overlap, so trade_id
    # statistics alone never exclude a file. A trade ID has one immutable trade
    # time: the time bound keeps the same matches and makes skipping effective.
    ranges = (clean.groupBy("symbol")
              .agg(F.min("trade_id").alias("first"), F.max("trade_id").alias("last"),
                   F.min("trade_timestamp_utc").alias("begin"),
                   F.max("trade_timestamp_utc").alias("end")).collect())
    relevant = F.lit(False)
    for row in ranges:
        relevant = relevant | ((F.col("symbol") == row.symbol) & F.col("trade_id").between(row.first, row.last)
                               & F.col("trade_timestamp_utc").between(row.begin, row.end))
    existing_keys = spark.read.format("delta").load(silver_path).where(relevant).select("symbol", "trade_id")
    new_rows = clean.join(existing_keys, on=["symbol", "trade_id"], how="left_anti").persist()
    try:
        inserted_count = new_rows.count()
        if inserted_count:
            new_rows.write.format("delta").mode("append").save(silver_path)
    finally:
        new_rows.unpersist()
    LOG.info(
        "Silver micro-batch=%d | valid candidates=%d | inserted=%d | invalid Bronze rows=%d",
        batch_id, totals.valid, inserted_count, totals.total - totals.valid,
    )


def _compute_features(history: DataFrame, new_keys: DataFrame, config: dict[str, Any]) -> DataFrame:
    """The 21 variables, model inputs and Z-score rule for the new candles only."""
    rows = add_rule_alert(
        add_model_inputs(add_market_features(history)),
        float(config["rule_zscore_threshold"]), float(config["extreme_price_zscore_threshold"]),
    ).withColumn("price_zscore_usable",
                 (F.col("volatility_60m") >= F.lit(float(config["low_std_floor_decimal"]))).cast("int"))
    return rows.join(new_keys, on=["symbol", "open_time"], how="inner").filter(finite(ML_FEATURES))


def _load_forecast(args: argparse.Namespace) -> dict[str, Any] | None:
    """Load the Spark MLlib risk classifier, or None for a run without it (replay)."""
    if not args.forecast_model_path:
        return None
    meta = json.loads(Path(args.forecast_metrics).read_text(encoding="utf-8"))
    model = PipelineModel.load(args.forecast_model_path)
    if meta["features"] != BASE_FEATURES or meta["model_uid"] != model.uid:
        raise ValueError("The saved risk classifier does not match its report or the 21-variable contract.")
    LOG.info("Loaded risk classifier %s | target=%s", model.uid, meta["target_kind"])
    return {"model": model, "threshold": float(meta["prediction_threshold_selected_on_validation"]),
            "target_kind": meta["target_kind"]}


def predict_risk(features: DataFrame, forecast: dict[str, Any]) -> DataFrame:
    """Classify the risk of a large move five minutes ahead; reads no anomaly output."""
    model = forecast["model"]
    return (add_clock(model.transform(features.select("symbol", "open_time", "data_origin", "close", *BASE_FEATURES)))
            .select("symbol", "open_time", "decision_time", "target_end_time", "outcome_due_at", "data_origin", "close",
                    vector_to_array("probability")[1].alias("probability_high_volatility"))
            .withColumn("predict_high_volatility", F.col("probability_high_volatility") >= forecast["threshold"])
            .withColumn("target_kind", F.lit(forecast["target_kind"]))
            .withColumn("model_uid", F.lit(model.uid))
            .withColumn("predicted_at_utc", F.current_timestamp()))


def _score_batch(rows: list[Any], bundle: dict[str, Any], source_columns: list[str]) -> Iterable[tuple[Any, ...]]:
    matrix = np.asarray(
        [[float(row[column]) for column in ML_FEATURES] for row in rows],
        dtype=np.float64,
    )
    scaled = bundle["scaler"].transform(matrix)
    iforest = -bundle["isolation_forest"].score_samples(scaled)
    kmeans = bundle["kmeans"].transform(scaled).min(axis=1)
    for index, row in enumerate(rows):
        yield tuple(row[column] for column in source_columns) + (
            float(iforest[index]),
            int(iforest[index] >= float(bundle["iforest_threshold"])),
            float(kmeans[index]),
            int(kmeans[index] >= float(bundle["kmeans_threshold"])),
        )


def _partition_scorer(bundle_broadcast: Any, source_columns: list[str], batch_size: int = 512):
    def score_partition(iterator: Iterable[Any]) -> Iterable[tuple[Any, ...]]:
        bundle = bundle_broadcast.value
        chunk: list[Any] = []
        for row in iterator:
            chunk.append(row)
            if len(chunk) >= batch_size:
                yield from _score_batch(chunk, bundle, source_columns)
                chunk = []
        if chunk:
            yield from _score_batch(chunk, bundle, source_columns)
    return score_partition


def _publish_alerts(alerts: DataFrame, kafka_bootstrap_servers: str, topic: str) -> None:
    payload_columns = [
        "alert_id", "symbol", "open_time", "data_origin", "close", "base_volume", "trade_count",
        "rule_score", "rule_alert", "iforest_score", "iforest_alert",
        "kmeans_distance_score", "kmeans_alert", "alert_sources", "alert_severity",
        "scored_at_utc",
    ]
    (alerts.select(
        F.col("alert_id").alias("key"),
        F.to_json(F.struct(*[F.col(name) for name in payload_columns])).alias("value"),
    )
        .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
        .write.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("topic", topic)
        .save())


def _process_gold_batch(
    spark: SparkSession,
    batch: DataFrame,
    batch_id: int,
    args: argparse.Namespace,
    config: dict[str, Any],
    model_broadcasts: dict[str, Any],
    forecast: dict[str, Any] | None = None,
) -> None:
    with ExitStack() as cleanup:
        # Stateful streaming batches must be fully consumed exactly once.
        # Cache before the first action, including the empty-watermark case.
        cleanup.callback(batch.persist().unpersist)
        if batch.count():
            _write_gold(spark, batch, batch_id, args, config, model_broadcasts, forecast)


def _check_candle_coverage(candles: DataFrame, silver: DataFrame, replay: bool) -> DataFrame:
    """Audit closed minutes without changing the checkpointed aggregation state.

    An event-time watermark alone cannot establish whether acquisition began
    mid-minute. Check trade ID continuity inside and across minute boundaries.
    Only an archive replay explicitly starting on a minute boundary can omit
    the first predecessor. The Silver read is bounded to the batch plus context.
    """
    bounds = candles.agg(F.min("open_time").alias("begin"), F.max("close_time").alias("end")).first()
    order = Window.partitionBy("symbol").orderBy("open_time")
    observed = (silver
        .where((F.col("trade_timestamp_utc") >= F.lit(bounds.begin) - F.expr("INTERVAL 1 MINUTE"))
               & (F.col("trade_timestamp_utc") < F.lit(bounds.end) + F.expr("INTERVAL 1 MINUTE")))
        .groupBy("symbol", F.date_trunc("minute", "trade_timestamp_utc").alias("open_time"))
        .agg(F.min("trade_id").alias("first_id"), F.max("trade_id").alias("last_id"),
             F.count("*").alias("observed_count"))
        .withColumn("previous_id", F.lag("last_id").over(order))
        .withColumn("next_id", F.lead("first_id").over(order)))
    checked = candles.join(observed, ["symbol", "open_time"], "left")
    continuous = (
        (F.col("observed_count") == F.col("trade_count"))
        & (F.col("last_id") - F.col("first_id") == F.col("trade_count") - 1)
        & ((F.col("first_id") - F.col("previous_id") == 1)
           | (F.lit(replay) & F.col("previous_id").isNull()))
        & (F.col("next_id") - F.col("last_id") == 1)
    )
    valid = (
        (F.col("low") > 0) & (F.col("low") <= F.least("open", "close"))
        & (F.col("high") >= F.greatest("open", "close"))
        & (F.col("base_volume") > 0) & (F.col("quote_volume") > 0) & (F.col("trade_count") > 0)
        & F.col("taker_buy_ratio").between(0, 1.0 + 1e-10)
        & (F.col("vwap") >= F.col("low") * (1.0 - 1e-10))
        & (F.col("vwap") <= F.col("high") * (1.0 + 1e-10))
    )
    return checked.withColumn(
        "quarantine_reason",
        F.when(~F.coalesce(valid, F.lit(False)), "INCONSISTENT_CANDLE")
         .when(~F.coalesce(continuous, F.lit(False)), "UNCONFIRMED_TRADE_COVERAGE"),
    )


def _write_gold(spark, batch, batch_id, args, config, model_broadcasts, forecast):
    candles = (batch.select(
        F.col("symbol"),
        F.col("window.start").alias("open_time"),
        F.col("window.end").alias("close_time"),
        F.col("open").cast("double").alias("open"),
        F.col("high").cast("double").alias("high"),
        F.col("low").cast("double").alias("low"),
        F.col("close").cast("double").alias("close"),
        F.col("base_volume").cast("double").alias("base_volume"),
        F.col("quote_volume").cast("double").alias("quote_volume"),
        F.col("trade_count").cast("long").alias("trade_count"),
        F.col("taker_buy_base_asset_volume").cast("double").alias("taker_buy_base_asset_volume"),
        F.col("taker_buy_ratio").cast("double").alias("taker_buy_ratio"),
        F.col("vwap").cast("double").alias("vwap"),
        F.lit(args.data_origin).alias("data_origin"),
        F.current_timestamp().alias("updated_at_utc"),
    ).dropDuplicates(["symbol", "open_time"]))

    silver = spark.read.format("delta").load(args.silver_path)
    checked = _settle(_check_candle_coverage(candles, silver, args.data_origin == "historical_replay"))
    rejected = checked.filter(F.col("quarantine_reason").isNotNull())
    if rejected.count():
        path = args.gold_candles_path.rstrip("/") + "_quarantine"
        _upsert_delta(spark, rejected, path, ("symbol", "open_time"))
        LOG.warning("Gold micro-batch=%d | isolated questionable candles at %s", batch_id, path)
    candles = checked.filter(F.col("quarantine_reason").isNull()).select(*CANDLE_SCHEMA.names)
    if candles.isEmpty():
        return
    new_keys = candles.select("symbol", "open_time")
    span = tuple(candles.agg(F.min("open_time").cast("string"), F.max("open_time").cast("string")).first())
    keys = ("symbol", "open_time")
    _upsert_delta(spark, candles, args.gold_candles_path, keys, span)

    bounds = new_keys.groupBy("symbol").agg(
        F.min("open_time").alias("_min_open_time"),
        F.max("open_time").alias("_max_open_time"),
    )
    history = (spark.read.format("delta").load(args.gold_candles_path)
        .join(bounds, on="symbol", how="inner")
        .filter(
            (F.col("open_time") >= F.col("_min_open_time") - F.expr("INTERVAL 61 MINUTES"))
            & (F.col("open_time") <= F.col("_max_open_time"))
        )
        .drop("_min_open_time", "_max_open_time"))

    features = _settle(_compute_features(history, new_keys, config))
    if args.gold_features_path:
        _upsert_delta(spark, features.select(
            "symbol", "open_time", "data_origin", "open", "high", "low", "close", "base_volume", "quote_volume",
            "trade_count", *BASE_FEATURES, F.current_timestamp().alias("computed_at_utc")),
            args.gold_features_path, keys, span)
    if forecast:
        # Insert only: the ledger keeps the forecast as it was first issued.
        _upsert_delta(spark, _settle(predict_risk(features, forecast)), args.gold_predictions_path, keys, span, insert_only=True)
    scored = score_features(spark, features, model_broadcasts)
    if scored is None:
        LOG.info("Gold micro-batch=%d: waiting for 62 consecutive valid candles.", batch_id)
        return
    scored_count = scored.count()
    _upsert_delta(spark, scored, args.gold_scores_path, keys, span)
    alerts = scored.filter(F.col("anomaly_alert"))
    _upsert_delta(spark, alerts, args.gold_alerts_path, keys, span)
    alert_count = alerts.count()
    if alert_count:
        _publish_alerts(alerts, args.kafka_bootstrap_servers, args.alert_topic)
    LOG.info(
        "Gold micro-batch=%d | feature rows scored=%d | anomaly alerts=%d",
        batch_id, scored_count, alert_count,
    )


def score_features(spark, features, model_broadcasts):
    """Apply identical models and severity rules to streaming and recovered candles."""
    source_columns = features.columns
    symbols = {row.symbol for row in features.select("symbol").distinct().collect()}

    scored_parts: list[DataFrame] = []
    score_schema = StructType(
        features.schema.fields + [
            StructField("iforest_score", DoubleType(), False),
            StructField("iforest_alert", IntegerType(), False),
            StructField("kmeans_distance_score", DoubleType(), False),
            StructField("kmeans_alert", IntegerType(), False),
        ]
    )
    for symbol in SUPPORTED_SYMBOLS:
        if symbol not in symbols:
            continue
        symbol_features = features.filter(F.col("symbol") == symbol)
        broadcast = model_broadcasts[symbol]
        scored_rdd = symbol_features.rdd.mapPartitions(
            _partition_scorer(broadcast, source_columns)
        )
        scored_parts.append(spark.createDataFrame(scored_rdd, schema=score_schema)
                            .withColumn("model_version", F.lit(broadcast.value["model_version"])))

    if not scored_parts:
        return None

    scored = scored_parts[0]
    for part in scored_parts[1:]:
        scored = scored.unionByName(part)

    sources = F.concat_ws(
        " | ",
        F.when(F.col("rule_alert") == 1, F.lit("RULE")),
        F.when(F.col("iforest_alert") == 1, F.lit("ISOLATION_FOREST")),
        F.when(F.col("kmeans_alert") == 1, F.lit("KMEANS")),
    )
    scored = (scored
        .withColumn("anomaly_alert", (F.col("rule_alert") == 1) | (F.col("iforest_alert") == 1) | (F.col("kmeans_alert") == 1))
        .withColumn("alert_sources", sources)
        .withColumn(
            "alert_severity",
            F.when((F.col("rule_alert") == 1) | ((F.col("iforest_alert") == 1) & (F.col("kmeans_alert") == 1)), "HIGH")
            .when(F.col("anomaly_alert"), "MEDIUM")
            .otherwise("NONE"),
        )
        .withColumn(
            "alert_id",
            F.concat_ws("_", F.col("symbol"), F.date_format("open_time", "yyyyMMddHHmm")),
        )
        .withColumn("scored_at_utc", F.current_timestamp()))

    return _settle(scored)


STARTED_AT = datetime.now(timezone.utc).isoformat()


def report_status(path, queries, state):
    if not path:
        return
    try:
        status = {"state": state, "timestamp": datetime.now(timezone.utc).isoformat(),
                  "started_at": STARTED_AT, "queries": {}}
        for query in queries:
            progress = query.lastProgress or {}
            status["queries"][query.name] = {
                "active": query.isActive,
                "rows_per_second": progress.get("inputRowsPerSecond"),
                "processed_rows_per_second": progress.get("processedRowsPerSecond"),
                "batch_ms": progress.get("batchDuration"),
                "kafka_messages_behind": next(
                    (float(source["metrics"]["maxOffsetsBehindLatest"]) for source in progress.get("sources", [])
                     if (source.get("metrics") or {}).get("maxOffsetsBehindLatest") is not None), None),
                "late_rows": sum(op["numRowsDroppedByWatermark"] for op in progress.get("stateOperators", []))
                             if progress else None,
            }
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(status, allow_nan=False), encoding="utf-8")
        temp.replace(path)
    except Exception:
        LOG.exception("Could not export stream status")


def main() -> None:
    args = parse_args()
    if args.data_origin == "historical_replay":
        if args.input_topic == "binance.trades.realtime.v1" or args.alert_topic == "binance.anomalies.realtime.v1":
            raise ValueError("Replay requires isolated input and alert topics")
    if args.input_topic == args.alert_topic:
        raise ValueError("Input and alert topics must be distinct")
    if bool(args.forecast_model_path) != bool(args.gold_predictions_path and args.forecast_metrics):
        raise ValueError("The risk classifier needs its model, its report and a predictions table")
    if args.trigger_seconds < 1 or args.max_offsets_per_trigger < 0:
        raise ValueError("trigger-seconds must be >= 1 and max-offsets-per-trigger >= 0")
    if args.bootstrap_minutes < 61 or args.bootstrap_max_age_hours < 1:
        raise ValueError("bootstrap-minutes must be >= 61 and bootstrap-max-age-hours >= 1")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    config = _load_project_config(args.config)
    bundles = _load_models(args.model_dir, config["symbols"])

    spark = (SparkSession.builder
        .appName("BinancePhase6CompleteRealtimePipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        # Every MERGE source is already settled (see _settle).
        .config("spark.databricks.delta.merge.materializeSource", "none")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    queries = []
    broadcasts: dict[str, Any] = {}
    try:
        forecast = _load_forecast(args)
        # Preserve any files and offsets created by the previous Parquet sink.
        # Its checkpoint cannot safely be reused for Delta replay.
        jvm = spark.sparkContext._jvm
        legacy_metadata = jvm.org.apache.hadoop.fs.Path(args.bronze_path.rstrip("/") + "/_spark_metadata")
        filesystem = legacy_metadata.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if filesystem.exists(legacy_metadata):
            raise RuntimeError("Legacy Parquet sink detected at Bronze. Use new Bronze/Silver/Gold paths "
                               "and checkpoints, and replay retained Kafka data from earliest.")
        _ensure_delta_table(spark, args.bronze_path, BRONZE_SCHEMA)
        _ensure_delta_table(spark, args.silver_path, SILVER_SCHEMA)
        _ensure_delta_table(spark, args.gold_candles_path, CANDLE_SCHEMA)
        if args.data_origin == "live_stream":
            historical_path = args.historical_feature_path or config.get("feature_delta_path", "")
            _bootstrap_candles(
                spark,
                _resolve_project_path(historical_path) if historical_path else "",
                args.gold_candles_path,
                args.bootstrap_minutes,
                args.bootstrap_max_age_hours,
            )

        for symbol, bundle in bundles.items():
            broadcasts[symbol] = spark.sparkContext.broadcast(bundle)

        # Build the writers before scheduling any work. For bounded replay
        # each reader must start only after its upstream Delta commits finish.
        silver_stream = spark.readStream.format("delta").load(args.silver_path)
        gold_aggregates = (silver_stream
            .withWatermark("trade_timestamp_utc", args.watermark_delay)
            .groupBy(F.window("trade_timestamp_utc", "1 minute").alias("window"), "symbol")
            .agg(
                F.min_by(F.col("price_decimal").cast("double"), F.struct("trade_timestamp_utc", "trade_id")).alias("open"),
                F.max(F.col("price_decimal").cast("double")).alias("high"),
                F.min(F.col("price_decimal").cast("double")).alias("low"),
                F.max_by(F.col("price_decimal").cast("double"), F.struct("trade_timestamp_utc", "trade_id")).alias("close"),
                F.sum(F.col("quantity_decimal").cast("double")).alias("base_volume"),
                F.sum(F.col("quote_quantity_decimal").cast("double")).alias("quote_volume"),
                F.count(F.lit(1)).cast("long").alias("trade_count"),
                F.sum(F.when(~F.col("buyer_maker"), F.col("quantity_decimal").cast("double")).otherwise(F.lit(0.0))).alias("taker_buy_base_asset_volume"),
            )
            .withColumn("taker_buy_ratio", F.when(F.col("base_volume") > 0, F.col("taker_buy_base_asset_volume") / F.col("base_volume")))
            .withColumn("vwap", F.when(F.col("base_volume") > 0, F.col("quote_volume") / F.col("base_volume"))))

        gold_query = (gold_aggregates.writeStream
            .queryName("binance_phase6_silver_to_gold_ml")
            .outputMode("append")
            .option("checkpointLocation", args.gold_checkpoint)
            .foreachBatch(lambda df, bid: _process_gold_batch(
                spark, df, bid, args, config, broadcasts, forecast)))

        bronze_stream = spark.readStream.format("delta").load(args.bronze_path)
        silver_query = (bronze_stream.writeStream
            .queryName("binance_phase6_bronze_to_silver")
            .outputMode("append")
            .option("checkpointLocation", args.silver_checkpoint)
            .foreachBatch(lambda df, bid: _process_silver_batch(spark, df, bid, args.silver_path)))

        bronze_stream_df = _build_bronze_stream(spark, args)
        # Spark's default file sink is Parquet. Without explicit Delta output,
        # Kafka offsets advance but Silver never sees the uncommitted files.
        bronze_query = (bronze_stream_df.writeStream
            .queryName("binance_phase6_kafka_to_bronze")
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", args.bronze_checkpoint))

        stages = [(bronze_query, args.bronze_path), (silver_query, None), (gold_query, None)]
        if args.available_now:
            for writer, path in stages:
                query = writer.trigger(availableNow=True).start(path)
                queries.append(query)
                query.awaitTermination()
                LOG.info("Drained %s: %s", query.name, query.lastProgress)
            print("PHASE6_AVAILABLE_NOW_COMPLETED")
            return
        for writer, path in reversed(stages):
            queries.append(writer.trigger(processingTime=f"{args.trigger_seconds} seconds").start(path))

        print("PHASE6_PIPELINE_STARTED")
        print(f"Bronze Delta: {args.bronze_path}")
        print(f"Silver Delta: {args.silver_path}")
        print(f"Gold candles Delta: {args.gold_candles_path}")
        print(f"Gold scores Delta: {args.gold_scores_path}")
        print(f"Gold alerts Delta: {args.gold_alerts_path}")
        print(f"Alert Kafka topic: {args.alert_topic}")
        print("Press Ctrl+C to stop all three streaming queries gracefully.")

        while True:
            report_status(args.health_file, queries, "running")
            if spark.streams.awaitAnyTermination(15):
                report_status(args.health_file, queries, "stopped")
                break
    except KeyboardInterrupt:
        report_status(args.health_file, queries, "stopped")
        LOG.info("Stop requested; stopping streaming queries...")
    except Exception:
        report_status(args.health_file, queries, "failed")
        raise
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        for broadcast in broadcasts.values():
            try:
                broadcast.destroy()
            except Exception:
                LOG.exception("Could not destroy model broadcast")
        spark.stop()


if __name__ == "__main__":
    main()
