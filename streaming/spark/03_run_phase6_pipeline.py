#!/usr/bin/env python3
"""Run the complete Phase 6 Binance stream: Kafka -> Bronze -> Silver -> Gold + ML alerts.

This is a continuous Structured Streaming application. It reuses the existing
Phase 5 Isolation Forest and MiniBatch K-Means bundles and the 21-variable
contract shared with the historical build and both model branches. No synthetic market events are generated.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import signal
import sys
import time
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import joblib
import numpy as np
from delta.tables import DeltaTable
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
from machine_learning.forecast.score import release_checkpoint  # noqa: E402
from machine_learning.features.market_features import (  # noqa: E402
    add_market_features, add_model_inputs, add_rule_alert, finite,
)
from streaming.common.phase6_contract import (  # noqa: E402
    BASE_FEATURES,
    ML_FEATURES,
    SUPPORTED_SYMBOLS,
)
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
    parser.add_argument("--gold-features-path", default="", help="Optional table holding the 21 live variables of each candle")
    parser.add_argument("--gold-scores-path", required=True)
    parser.add_argument("--gold-alerts-path", required=True)
    parser.add_argument("--gold-checkpoint", required=True)
    parser.add_argument("--config", default=str(ROOT / "config" / "anomaly_detection.json"))
    parser.add_argument("--model-dir", default=str(ROOT / "models" / "anomaly_detection"))
    parser.add_argument("--historical-feature-path", default="")
    parser.add_argument("--bootstrap-minutes", type=int, default=120)
    parser.add_argument("--bootstrap-max-age-hours", type=int, default=1)
    parser.add_argument("--watermark-delay", default="2 minutes")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--disable-sql-codegen", action="store_true", help="Optional local low-CPU mode; preserve SQL semantics while avoiding per-batch compilation")
    parser.add_argument("--run-seconds", type=int, default=0, help="Bounded live observation, then stop with checkpoints retained (0 = unlimited)")
    parser.add_argument("--recovery-file", type=Path, help="Optional official closed REST candles, context only")
    parser.add_argument("--inline-snapshot", action="store_true", help="Export current Gold in this driver; PostgreSQL publication remains in the controller")
    parser.add_argument("--forecast-inline", action="store_true", help="Record the existing return-1pct RF immediately after a closed live candle, in this driver")
    parser.add_argument("--health-file", type=Path, help="Optional atomic live status for Prometheus")
    parser.add_argument("--outcome-interval-seconds", type=int, default=300, help="Minimum delay between two evaluations of due forecasts, after publication (0 = deferred evaluation only)")
    parser.add_argument("--monitoring-interval-seconds", type=int, default=300, help="Minimum delay between two drift/performance reports; needs --gold-features-path and --inline-snapshot (0 = none)")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=0)
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--isolated-output-root", default="",
                        help="Experiment only: write forecast, ledger and outcome tables under this folder (live paths untouched)")
    parser.add_argument("--isolated-files-dir", default="",
                        help="Experiment only, with --isolated-output-root: folder for the outcome report and dashboard snapshot")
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


def _upsert_delta(spark: SparkSession, df: DataFrame, path: str, keys: tuple[str, ...]) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    (DeltaTable.forPath(spark, path).alias("t")
        .merge(df.alias("s"), condition)
        .withSchemaEvolution()
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())


def _small_session(spark: SparkSession) -> SparkSession:
    """Session for frames of a few hundred rows: one partition and no adaptive replanning.

    It shares the SparkContext and tables. The streaming queries, their state
    partitioning and their checkpoints keep the original session settings.
    """
    session = spark.newSession()
    for key, value in (("spark.sql.session.timeZone", "UTC"),
                       ("spark.sql.shuffle.partitions", "1"),
                       ("spark.sql.adaptive.enabled", "false"),
                       ("spark.databricks.delta.snapshotPartitions", "1"),
                       # Files above 32 MB are left alone, so that maintenance stays short.
                       ("spark.databricks.delta.optimize.minFileSize", str(32 * 1024**2)),
                       ("spark.databricks.delta.optimize.maxFileSize", str(64 * 1024**2)),
                       ("spark.databricks.delta.optimize.maxThreads", "1"),
                       ("spark.databricks.delta.schema.autoMerge.enabled", "false")):
        session.conf.set(key, value)
    for key in ("spark.sql.codegen.wholeStage", "spark.sql.codegen.factoryMode"):
        session.conf.set(key, spark.conf.get(key))
    return session


def _local_frame(spark: SparkSession, rows: list[dict[str, Any]], schema: StructType) -> DataFrame:
    """Build a one-partition driver-local frame from already collected rows."""
    return spark.createDataFrame(
        [tuple(row[name] for name in schema.names) for row in rows], schema).coalesce(1)


def _insert_or_merge(spark, frame, path, keys, may_exist):
    """Append new keys; a replayed batch, whose keys exist, goes through the keyed MERGE."""
    if may_exist:
        _upsert_delta(spark, frame, path, keys)
    else:
        frame.write.format("delta").mode("append").option("mergeSchema", "true").save(path)


def _load_models(model_dir: str, symbols: Iterable[str]) -> dict[str, dict[str, Any]]:
    import sklearn
    if sklearn.__version__ != "1.7.1":
        raise RuntimeError(f"Phase 5 bundles require scikit-learn 1.7.1, found {sklearn.__version__}")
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
        & (F.col("source").isin(expected_sources))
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
    # One pass gives the totals and the trade range of every market.
    is_valid = F.coalesce(F.col("is_valid_trade"), F.lit(False))
    summary = (batch.groupBy("symbol").agg(
        F.count("*").alias("total"), F.count_if(is_valid).alias("valid"),
        F.min(F.when(is_valid, F.col("trade_id"))).alias("first"),
        F.max(F.when(is_valid, F.col("trade_id"))).alias("last")).collect())
    total, valid = sum(r.total for r in summary), sum(r.valid for r in summary)
    if total > valid:
        _upsert_delta(spark, batch.filter(~is_valid).withColumn("quarantined_at_utc", F.current_timestamp()),
                      silver_path.rstrip("/") + "_quarantine",
                      ("kafka_topic", "kafka_partition", "kafka_offset"))
    if not valid:
        if total:
            LOG.warning("Silver micro-batch=%d | invalid Bronze rows=%d", batch_id, total)
        return
    ordering = Window.partitionBy("symbol", "trade_id").orderBy("kafka_timestamp", "kafka_partition", "kafka_offset")
    clean = (batch
        .filter(F.col("is_valid_trade") == F.lit(True))
        .withColumns({
            "price_decimal": F.expr("try_cast(price AS DECIMAL(38, 18))"),
            "quantity_decimal": F.expr("try_cast(quantity AS DECIMAL(38, 18))"),
            "quote_quantity_decimal": F.expr("try_cast(quote_quantity AS DECIMAL(38, 18))")})
        .filter(
            F.col("symbol").isin(*SUPPORTED_SYMBOLS)
            & F.col("trade_id").isNotNull()
            & (F.col("price_decimal") > 0)
            & (F.col("quantity_decimal") > 0)
            & (F.col("quote_quantity_decimal") > 0)
            & F.col("trade_timestamp_utc").isNotNull()
        )
        .withColumns({
            "taker_side": F.when(~F.col("buyer_maker"), F.lit("BUY")).otherwise(F.lit("SELL")),
            "silver_processed_at_utc": F.current_timestamp(),
            "_rank": F.row_number().over(ordering)})
        .filter(F.col("_rank") == 1).drop("_rank"))
    # Silver is append-only because Gold consumes it as a Delta streaming source.
    # A MERGE would create remove/update actions that a downstream Delta stream
    # rejects by default. The anti-join makes foreachBatch retries idempotent.
    # Bound the key lookup by symbol and trade range so Delta can skip old
    # files. A retry must check the same range, including already inserted IDs.
    relevant = F.lit(False)
    for row in summary:
        if row.valid:
            relevant = relevant | ((F.col("symbol") == row.symbol) & F.col("trade_id").between(row.first, row.last))
    existing_keys = spark.read.format("delta").load(silver_path).where(relevant).select("symbol", "trade_id")
    new_rows = clean.join(existing_keys, on=["symbol", "trade_id"], how="left_anti")
    before = _committed(silver_path)
    # A single file per batch: fewer files to open in later lookups and Gold audits.
    new_rows.select(*SILVER_SCHEMA.names).coalesce(1).write.format("delta").mode("append").save(silver_path)
    LOG.info(
        "Silver micro-batch=%d | valid candidates=%d | inserted=%s | invalid Bronze rows=%d",
        batch_id, valid, _last_commit_rows(silver_path, before), total - valid,
    )


COMPACTION_SECONDS = 3600
_next_compaction: dict[str, float] = {}


def _compact(spark: SparkSession, *paths: str) -> None:
    """Merge the small files that streaming leaves behind, at most once an hour per table.

    Two live days left about 5,000 files per table and slowed every lookup. The
    rows do not change and Delta marks the commit so that streaming readers
    ignore it. Called between two batches of the query that updates the table;
    Bronze is only ever appended to, which cannot conflict either.
    """
    for path in paths:
        now = time.monotonic()
        # The first one waits ten minutes, so that a restart catches up first.
        if not path or now < _next_compaction.setdefault(path, now + 600):
            continue
        _next_compaction[path] = now + COMPACTION_SECONDS
        try:
            if not DeltaTable.isDeltaTable(spark, path):
                continue
            files = DeltaTable.forPath(spark, path).detail().first()["numFiles"]
            if files < 50:
                continue
            result = DeltaTable.forPath(spark, path).optimize().executeCompaction().first()["metrics"]
            LOG.info("COMPACTION table=%s files=%d removed=%d added=%d seconds=%.1f", Path(path).name, files,
                     result["numFilesRemoved"], result["numFilesAdded"], time.monotonic() - now)
        except Exception:  # maintenance only: it must never stop the collection
            LOG.exception("Compaction postponed for %s", path)


def _committed(path: str) -> int:
    from monitoring.export_snapshot import committed_version
    return committed_version(path)


def _last_commit_rows(path: str, before: int) -> int | str:
    """Rows recorded by Delta for the commit just made (0 if a replay added nothing)."""
    try:
        version = _committed(path)
        if version == before:
            return 0
        with (Path(path) / "_delta_log" / f"{version:020d}.json").open(encoding="utf-8") as source:
            for line in source:
                if line.startswith('{"commitInfo"'):
                    return int(json.loads(line)["commitInfo"]["operationMetrics"]["numOutputRows"])
    except (OSError, ValueError, KeyError):
        pass
    return "unknown"


def _compute_features(history: DataFrame, new_keys: DataFrame, config: dict[str, Any]) -> DataFrame:
    """The 21 variables, model inputs and Z-score rule for the new candles only."""
    rows = add_rule_alert(
        add_model_inputs(add_market_features(history)),
        float(config["rule_zscore_threshold"]), float(config["extreme_price_zscore_threshold"]),
    ).withColumn("price_zscore_usable",
                 (F.col("volatility_60m") >= F.lit(float(config["low_std_floor_decimal"]))).cast("int"))
    return rows.join(new_keys, on=["symbol", "open_time"], how="inner").filter(finite(ML_FEATURES))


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


def _pin_batch_frame(frame, cleanup):
    """Freeze this batch's values independently of concurrent Delta cache refreshes."""
    pinned = frame.localCheckpoint(eager=True)
    cleanup.callback(release_checkpoint, pinned)
    return pinned


def _process_gold_batch(
    spark: SparkSession,
    batch: DataFrame,
    batch_id: int,
    args: argparse.Namespace,
    config: dict[str, Any],
    model_broadcasts: dict[str, Any],
) -> None:
    with ExitStack() as cleanup:
        # Delta writes invalidate SQL caches. Detach the fully consumed batch
        # first so later actions cannot re-evaluate its stateful input plan.
        materialized = batch.localCheckpoint(eager=True)
        cleanup.callback(release_checkpoint, materialized)
        if not materialized.isEmpty():
            _write_gold(spark, materialized, batch_id, args, config, model_broadcasts, cleanup)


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


def _recovery_rows(path: Path, wanted: set[tuple[str, datetime]]) -> list[dict[str, Any]]:
    """Read only the missing context minutes from the official REST snapshot.

    Same rules as ensure_valid in 04_publish_unified_candles. Any invalid
    needed minute makes the whole context unavailable: the missing minutes then
    leave the features null and the batch is not scored.
    """
    if not wanted or not path.is_file():
        return []
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    found: dict[tuple[str, datetime], dict[str, Any]] = {}
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            raw = json.loads(line)
            opened = datetime.fromisoformat(raw["open_time"]).astimezone(timezone.utc).replace(tzinfo=None)
            key = (raw["symbol"], opened)
            if key not in wanted:
                continue
            row = {name: float(raw[name]) for name in (
                "open", "high", "low", "close", "base_volume", "quote_volume", "taker_buy_base_asset_volume")}
            ratio = raw["taker_buy_ratio"]
            count = raw["trade_count"]
            closed = opened + timedelta(minutes=1)
            if (key in found or type(count) is not int or count < 0 or opened.second or opened.microsecond or closed > now
                    or not all(math.isfinite(v) for v in row.values())
                    or not 0 < row["low"] <= min(row["open"], row["close"]) <= max(row["open"], row["close"]) <= row["high"]
                    or row["quote_volume"] < 0 or not 0 <= row["taker_buy_base_asset_volume"] <= row["base_volume"]
                    or (row["base_volume"] > 0 if ratio is None else not 0 <= ratio <= 1)):
                raise ValueError(f"Invalid official context candle at {key}")
            found[key] = row | dict(
                symbol=key[0], open_time=opened, close_time=closed, trade_count=count,
                taker_buy_ratio=None if ratio is None else float(ratio),
                vwap=row["quote_volume"] / row["base_volume"] if row["base_volume"] else None,
                data_origin="exchange_backfill", updated_at_utc=None)
    except (OSError, ValueError, KeyError, TypeError):
        LOG.exception("Official context unavailable; minutes needing it will not be scored")
        return []
    return list(found.values())


def _write_gold(spark, batch, batch_id, args, config, model_broadcasts, cleanup):
    stage_clock = time.monotonic()
    def measured(stage):
        nonlocal stage_clock
        now = time.monotonic()
        LOG.info("GOLD_STAGE_TIMING batch=%d stage=%s seconds=%.3f", batch_id, stage, now-stage_clock)
        stage_clock = now

    closed = (batch.select(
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
    ).dropDuplicates(["symbol", "open_time"]).collect())
    # Closed candles are a few rows per minute. Every later step works on these
    # collected values in one small partition instead of re-reading Delta.
    spark = getattr(args, "_small_session", None) or spark
    candles = _local_frame(spark, [r.asDict() for r in closed], CANDLE_SCHEMA)
    silver = spark.read.format("delta").load(args.silver_path)
    checked = _pin_batch_frame(
        _check_candle_coverage(candles, silver, args.data_origin == "historical_replay"), cleanup)
    audited = checked.collect()
    accepted = [{name: r[name] for name in CANDLE_SCHEMA.names} for r in audited if r.quarantine_reason is None]
    if len(accepted) < len(audited):
        path = args.gold_candles_path.rstrip("/") + "_quarantine"
        _upsert_delta(spark, checked.filter(F.col("quarantine_reason").isNotNull()), path, ("symbol", "open_time"))
        LOG.warning("Gold micro-batch=%d | isolated questionable candles at %s", batch_id, path)
    LOG.info("Gold micro-batch=%d | closed candles=%d | rejected=%d", batch_id, len(audited), len(audited) - len(accepted))
    if not accepted:
        return
    measured("coverage_and_quarantine")

    bounds = {s: (min(m), max(m)) for s in SUPPORTED_SYMBOLS
              if (m := [r["open_time"] for r in accepted if r["symbol"] == s])}
    context = timedelta(minutes=61)
    nearby = F.lit(False)
    for symbol, (first, last) in bounds.items():
        nearby = nearby | ((F.col("symbol") == symbol) & F.col("open_time").between(F.lit(first - context), F.lit(last)))
    stored = {(r["symbol"], r["open_time"]): r.asDict() for r in
              spark.read.format("delta").load(args.gold_candles_path).where(nearby).select(*CANDLE_SCHEMA.names).collect()}
    new_keys = {(r["symbol"], r["open_time"]) for r in accepted}
    replayed = bool(new_keys & stored.keys())
    _insert_or_merge(spark, _local_frame(spark, accepted, CANDLE_SCHEMA), args.gold_candles_path,
                     ("symbol", "open_time"), replayed)
    measured("candle_delta_commit")

    known = stored | {(r["symbol"], r["open_time"]): r for r in accepted}
    # Fill only missing context from the official REST snapshot. No REST row is
    # persisted as a live trade-derived candle or emitted as a live alert.
    if args.data_origin == "live_stream" and args.recovery_file:
        wanted = {(symbol, first - context + timedelta(minutes=i)) for symbol, (first, last) in bounds.items()
                  for i in range(int((last - first + context).total_seconds() // 60) + 1)} - known.keys()
        recovered = _recovery_rows(args.recovery_file, wanted)
        known |= {(r["symbol"], r["open_time"]): r for r in recovered}
        LOG.info("Gold micro-batch=%d | context minutes missing=%d | filled from REST=%d",
                 batch_id, len(wanted), len(recovered))
    history = _pin_batch_frame(_local_frame(spark, [known[k] for k in sorted(known)], CANDLE_SCHEMA), cleanup)
    measured("context")

    forecasts = None
    if getattr(args, "forecast_inline", False) and args.data_origin == "live_stream":
        forecasts = _issue_forecasts(spark, history, known, args)
        measured("prospective_rf")

    keys = _local_frame(spark, [dict(symbol=s, open_time=t) for s, t in sorted(new_keys)],
                        StructType([CANDLE_SCHEMA["symbol"], CANDLE_SCHEMA["open_time"]]))
    features = _compute_features(history, keys, config)
    scored = score_features(spark, features, model_broadcasts)
    scored_rows, alert_rows = [], []
    if scored is None:
        LOG.info("Gold micro-batch=%d: waiting for 62 consecutive valid candles.", batch_id)
        measured("anomaly_features_and_inference")
    else:
        scored = _pin_batch_frame(scored, cleanup)
        scored_rows = [r.asDict() for r in scored.collect()]
        alert_rows = [r for r in scored_rows if r["anomaly_alert"]]
        measured("anomaly_features_and_inference")
        # Scores and alerts are only ever written after their candle, so their
        # keys can already exist only when the candle itself was replayed.
        _insert_or_merge(spark, scored, args.gold_scores_path, ("symbol", "open_time"), replayed)
        if args.gold_features_path:
            _insert_or_merge(spark, scored.select(
                "symbol", "open_time", "data_origin", "open", "high", "low", "close", "base_volume", "quote_volume",
                "trade_count", *BASE_FEATURES, F.current_timestamp().alias("computed_at_utc")),
                args.gold_features_path, ("symbol", "open_time"), replayed)
        if alert_rows:
            alerts = scored.filter(F.col("anomaly_alert"))
            _insert_or_merge(spark, alerts, args.gold_alerts_path, ("symbol", "open_time"), replayed)
            # At least once: alert_id is stable, consumers must deduplicate on it.
            _publish_alerts(alerts, args.kafka_bootstrap_servers, args.alert_topic)
        measured("scores_alerts_delta_and_kafka")
    LOG.info(
        "Gold micro-batch=%d | feature rows scored=%d | anomaly alerts=%d",
        batch_id, len(scored_rows), len(alert_rows),
    )
    view = getattr(args, "_live_view", None)
    if view is not None:
        from monitoring import export_snapshot as dashboard
        try:
            view.merge("candles", args.gold_candles_path, accepted, dashboard.CANDLE_FIELDS)
            if scored_rows:
                view.merge("scores", args.gold_scores_path, scored_rows, dashboard.SCORE_FIELDS)
            if alert_rows:
                view.merge("alerts", args.gold_alerts_path, alert_rows, dashboard.ALERT_FIELDS)
            if forecasts is not None:
                view.replace("forecasts", FORECAST_LIVE_PATH, forecasts, dashboard.FORECAST_FIELDS)
                if forecasts:
                    view.merge("issued", FORECAST_LEDGER_PATH, forecasts, dashboard.FORECAST_FIELDS)
            view.publish(args._view_args)
        except OSError:
            LOG.exception("Snapshot publication unavailable; committed Gold retained, retry on the next closed batch")
        measured("inline_snapshot")
        # After publication, so that it never delays fresh candles or forecasts.
        if args.forecast_inline and _evaluate_due_forecasts(spark, history, known, args):
            measured("due_outcomes")
        if _monitor_models(spark, args):
            measured("model_monitoring")


LAKE = "/home/jovyan/lakehouse"
RF_MODEL_PATH = LAKE + "/models/volatility-rf-return-1pct-v2"
FORECAST_LIVE_PATH = LAKE + "/gold/binance_volatility_forecast_live_return-1pct-v2"
FORECAST_LEDGER_PATH = LAKE + "/gold/binance_volatility_forecast_ledger_return-1pct-v2"
OUTCOMES_PATH = LAKE + "/gold/binance_volatility_outcomes_return-1pct-v2"
OUTCOME_REPORT = str(ROOT / "monitoring/live-outcomes-return-1pct-v2.json")
SNAPSHOT_OUTPUT = str(ROOT / "monitoring/snapshot.json")
PROVENANCE_OUTPUT = str(ROOT / "monitoring/live-provenance.json")
MONITORING_OUTPUT = str(ROOT / "monitoring/model-monitoring.json")
MONITORING_HISTORY = LAKE + "/gold/binance_model_monitoring"
CANONICAL_AUDIT = ROOT / "monitoring/convergence-recent.json"


def _isolate_outputs(root: str, files: str) -> None:
    """Redirect every forecast and dashboard write of this driver (experiments only)."""
    global FORECAST_LIVE_PATH, FORECAST_LEDGER_PATH, OUTCOMES_PATH, OUTCOME_REPORT, SNAPSHOT_OUTPUT, PROVENANCE_OUTPUT
    global MONITORING_OUTPUT, MONITORING_HISTORY
    root, files = root.rstrip("/"), (files or root).rstrip("/")
    FORECAST_LIVE_PATH, FORECAST_LEDGER_PATH, OUTCOMES_PATH = (root + "/forecast_live", root + "/forecast_ledger", root + "/outcomes")
    OUTCOME_REPORT, SNAPSHOT_OUTPUT = files + "/live-outcomes.json", files + "/snapshot.json"
    PROVENANCE_OUTPUT = files + "/live-provenance.json"
    MONITORING_OUTPUT, MONITORING_HISTORY = files + "/model-monitoring.json", root + "/model_monitoring"


def _write_live_provenance(args) -> None:
    """Record this driver's own source: replay is true only for an archive-replay driver.

    The deferred canonical convergence audit, if one exists, is attached unchanged;
    it is produced by Consolidate, never by the live driver.
    """
    canonical = CANONICAL_AUDIT
    record = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": "inline_live_driver",
        "replay_enabled": args.data_origin == "historical_replay",
        "data_origin": args.data_origin,
        "input_topic": args.input_topic,
        "canonical_convergence": json.loads(canonical.read_text(encoding="utf-8")) if canonical.is_file() else None,
    }
    target = Path(PROVENANCE_OUTPUT)
    target.parent.mkdir(parents=True, exist_ok=True)
    pending = target.with_suffix(".pending")
    pending.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    pending.replace(target)


def _issue_forecasts(spark, history, known, args) -> list[dict[str, Any]]:
    """Record the return-1pct RF forecasts whose five-minute deadline is still ahead."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    eligible = any(r["data_origin"] == "live_stream" and r["open_time"] + timedelta(minutes=6) > now
                   for r in known.values())
    if not eligible and getattr(args, "_forecast_view_empty", False):
        LOG.info("FORECAST_NOT_AVAILABLE: every new candle is past its five-minute deadline")
        return []
    from machine_learning.forecast import score as forecast_score
    published: list[dict[str, Any]] = []
    forecast_score.main([
        "--candles-path", args.gold_candles_path, "--model-path", RF_MODEL_PATH,
        "--metrics", str(ROOT / "monitoring/forecast-metrics-return-1pct-v2.json"),
        "--output-path", FORECAST_LIVE_PATH, "--ledger-path", FORECAST_LEDGER_PATH,
    ], session=spark, candles_frame=history, model_cache=args._forecast_models, published=published)
    args._forecast_view_empty = not published
    for row in published:
        args._pending_outcomes.add((row["symbol"], row["open_time"]))
        LOG.info("FORECAST_LEAD symbol=%s candle=%s recorded_lead_seconds=%.1f", row["symbol"], row["open_time"],
                 (row["outcome_due_at"] - row["recorded_at_utc"]).total_seconds())
    return published


def _evaluate_due_forecasts(spark, history, known, args) -> bool:
    """Match due forecasts with real closed candles, at most every few minutes."""
    if not args.outcome_interval_seconds or time.monotonic() < args._next_outcomes:
        return False
    ready = {(s, t) for s, t in args._pending_outcomes
             if all((s, t + timedelta(minutes=i)) in known for i in range(6))}
    if not ready:
        return False
    from machine_learning.forecast import evaluate_live
    from monitoring import export_snapshot as dashboard
    evaluate_live.main(["--candles-path", args.gold_candles_path, "--ledger-path", FORECAST_LEDGER_PATH,
        "--output-path", OUTCOMES_PATH, "--report", OUTCOME_REPORT],
        session=spark, candles_frame=history)
    args._pending_outcomes -= ready
    args._live_view.base["outcomes"] = dashboard.load_tables(args._view_args, spark, only=("outcomes",))["outcomes"]
    args._next_outcomes = time.monotonic() + args.outcome_interval_seconds
    LOG.info("DUE_FORECASTS_EVALUATED count=%d still_pending=%d", len(ready), len(args._pending_outcomes))
    return True


def _monitor_models(spark, args) -> bool:
    """Drift, alert rates and realized performance of both branches, every few minutes."""
    if not (args.monitoring_interval_seconds and args.gold_features_path) or time.monotonic() < args._next_monitoring:
        return False
    args._next_monitoring = time.monotonic() + args.monitoring_interval_seconds
    from monitoring import model_monitor
    try:
        model_monitor.publish(spark, model_monitor.parse([
            "--features", args.gold_features_path, "--scores", args.gold_scores_path,
            "--predictions", FORECAST_LEDGER_PATH, "--candles", args.gold_candles_path, "--silver", args.silver_path,
            "--output", MONITORING_OUTPUT, "--history", MONITORING_HISTORY]))
    except Exception:  # follow-up only: it must never stop the collection
        LOG.exception("Model monitoring unavailable; retry after the interval")
        return False
    return True


def _prepare_live_view(spark, args, bundles) -> None:
    """Load the dashboard rows and unevaluated forecasts once, before the queries start."""
    from monitoring import export_snapshot as dashboard
    _write_live_provenance(args)
    args._view_args = dashboard.parse([
        "--candles", args.gold_candles_path, "--scores", args.gold_scores_path, "--alerts", args.gold_alerts_path,
        "--candle-view", "trade_derived_gold", "--forward-predictions", FORECAST_LIVE_PATH, "--issued", FORECAST_LEDGER_PATH, "--outcomes", OUTCOMES_PATH,
        "--metrics", str(ROOT / "monitoring/forecast-metrics-return-1pct-v2.json"),
        "--convergence-audit", PROVENANCE_OUTPUT,
        "--live-outcome-report", OUTCOME_REPORT,
        "--output", SNAPSHOT_OUTPUT])
    args._live_view = dashboard.LiveView(dashboard.load_tables(args._view_args, spark))
    # The dashboard draws each score against the threshold stored with its model.
    args._live_view.base["detector_thresholds"] = {
        symbol: {"iforest_threshold": float(bundle["iforest_threshold"]), "kmeans_threshold": float(bundle["kmeans_threshold"])}
        for symbol, bundle in bundles.items()}
    args._pending_outcomes = set()
    args._next_outcomes = args._next_monitoring = 0.0
    if DeltaTable.isDeltaTable(spark, FORECAST_LEDGER_PATH):
        ledger = spark.read.format("delta").load(FORECAST_LEDGER_PATH).where(
            (F.col("recorded_at_utc") < F.col("outcome_due_at"))
            & (F.col("open_time") > F.current_timestamp() - F.expr("INTERVAL 1 HOUR")))
        if DeltaTable.isDeltaTable(spark, OUTCOMES_PATH):
            ledger = ledger.join(spark.read.format("delta").load(OUTCOMES_PATH),
                                 ["symbol", "open_time", "model_uid", "target_kind"], "left_anti")
        args._pending_outcomes = {(r.symbol, r.open_time) for r in ledger.select("symbol", "open_time").collect()}


def score_features(spark, features, model_broadcasts):
    """Apply identical models and severity rules to streaming and recovered candles."""
    source_columns = features.columns
    rows = features.collect()
    if not rows:
        return None
    score_schema = StructType(
        features.schema.fields + [
            StructField("iforest_score", DoubleType(), False),
            StructField("iforest_alert", IntegerType(), False),
            StructField("kmeans_distance_score", DoubleType(), False),
            StructField("kmeans_alert", IntegerType(), False),
            StructField("model_version", StringType(), False),
        ]
    )
    values: list[tuple[Any, ...]] = []
    for symbol in SUPPORTED_SYMBOLS:
        selected = [row for row in rows if row.symbol == symbol]
        if selected:
            bundle = model_broadcasts[symbol].value
            values.extend(row + (str(bundle["model_version"]),) for row in _score_batch(selected, bundle, source_columns))
    scored = spark.createDataFrame(values, schema=score_schema).coalesce(1)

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

    return scored


def report_status(path, queries, state):
    if not path:
        return
    try:
        status = {"state": state, "stop_protocol": "signal-flag-v1", "timestamp": datetime.now(timezone.utc).isoformat(), "queries": {}}
        for query in queries:
            progress = query.lastProgress or {}
            status["queries"][query.name] = {
                "active": query.isActive,
                "query_id": str(query.id),
                "run_id": str(query.runId),
                "batch_id": progress.get("batchId"),
                "input_rows": progress.get("numInputRows"),
                "processed_rows_per_second": progress.get("processedRowsPerSecond"),
                "watermark": progress.get("eventTime", {}).get("watermark"),
                "max_event_time": progress.get("eventTime", {}).get("max"),
                "rows_per_second": progress.get("inputRowsPerSecond"),
                "batch_ms": progress.get("batchDuration"),
                "kafka_messages_behind": next(
                    (float(source["metrics"]["maxOffsetsBehindLatest"]) for source in progress.get("sources", [])
                     if (source.get("metrics") or {}).get("maxOffsetsBehindLatest") is not None), None),
                "durations_ms": progress.get("durationMs", {}),
                "sources": [{key: source.get(key) for key in ("description", "startOffset", "endOffset", "latestOffset", "numInputRows", "metrics")}
                            for source in progress.get("sources", [])],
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
    if args.isolated_output_root:
        _isolate_outputs(args.isolated_output_root, args.isolated_files_dir)
    if args.data_origin == "historical_replay":
        if args.input_topic == "binance.trades.realtime.v1" or args.alert_topic == "binance.anomalies.realtime.v1":
            raise ValueError("Replay requires isolated input and alert topics")
    if args.input_topic == args.alert_topic:
        raise ValueError("Input and alert topics must be distinct")
    if args.trigger_seconds < 1 or args.max_offsets_per_trigger < 0 or args.run_seconds < 0:
        raise ValueError("trigger-seconds must be >= 1; max-offsets-per-trigger and run-seconds must be >= 0")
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
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if args.disable_sql_codegen:
        spark.conf.set("spark.sql.codegen.wholeStage", "false")
        spark.conf.set("spark.sql.codegen.factoryMode", "NO_CODEGEN")
        LOG.info("Local low-CPU mode: SQL code generation disabled; business rules unchanged")

    queries = []
    broadcasts: dict[str, Any] = {}
    exit_state = "stopped"
    stop_signal = None

    def request_stop(signum, _frame):
        # No gateway calls from a signal handler: request normal loop shutdown.
        nonlocal stop_signal
        stop_signal = signum

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)
    try:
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

        if args.forecast_inline:
            from pyspark.ml import PipelineModel
            from machine_learning.forecast.volatility import FEATURES as RF_FEATURES
            from machine_learning.forecast.contract import RETURN_TARGET
            path = RF_MODEL_PATH
            meta = json.loads((ROOT/"monitoring/forecast-metrics-return-1pct-v2.json").read_text(encoding="utf-8"))
            clock = time.monotonic()
            model = PipelineModel.load(path)
            if model.uid != meta.get("model_uid") or meta.get("features") != RF_FEATURES or meta.get("target_kind") != RETURN_TARGET:
                raise ValueError("Startup RF/report UID, 21-variable contract or return-1pct target differs")
            args._forecast_models = {path:model}
            LOG.info("RF_STARTUP_READY uid=%s seconds=%.3f; producer may start only after query readiness",model.uid,time.monotonic()-clock)


        args._small_session = _small_session(spark)
        if args.inline_snapshot:
            _prepare_live_view(args._small_session, args, bundles)
            LOG.info("LIVE_VIEW_READY pending_outcomes=%d", len(args._pending_outcomes))

        maintained = args.data_origin == "live_stream" and not args.isolated_output_root

        def silver_batch(df, batch_id):
            _process_silver_batch(spark, df, batch_id, args.silver_path)
            if maintained:
                _compact(args._small_session, args.bronze_path, args.silver_path)

        def gold_batch(df, batch_id):
            _process_gold_batch(spark, df, batch_id, args, config, broadcasts)
            if maintained:
                _compact(args._small_session, args.gold_candles_path, args.gold_scores_path, args.gold_features_path,
                         FORECAST_LEDGER_PATH, OUTCOMES_PATH)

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
            .foreachBatch(gold_batch))

        bronze_stream = spark.readStream.format("delta").load(args.bronze_path)
        silver_query = (bronze_stream.writeStream
            .queryName("binance_phase6_bronze_to_silver")
            .outputMode("append")
            .option("checkpointLocation", args.silver_checkpoint)
            .foreachBatch(silver_batch))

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
                if stop_signal is not None:
                    return
                query = writer.trigger(availableNow=True).start(path)
                queries.append(query)
                while not query.awaitTermination(5):
                    report_status(args.health_file, queries, "draining")
                    if stop_signal is not None:
                        LOG.info("Stop requested during bounded drain; preserving checkpoints")
                        return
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

        deadline = time.monotonic() + args.run_seconds if args.run_seconds else None
        while True:
            if stop_signal is not None:
                LOG.info("Stop requested (signal %s); preserving checkpoints", stop_signal)
                report_status(args.health_file, queries, "stopped")
                break
            if deadline is not None and time.monotonic() >= deadline:
                LOG.info("Bounded observation completed; stopping with checkpoints preserved")
                report_status(args.health_file, queries, "stopped")
                break
            report_status(args.health_file, queries, "running")
            # PySpark accepts seconds, unlike the JVM API.
            if spark.streams.awaitAnyTermination(15):
                report_status(args.health_file, queries, "stopped")
                break
    except KeyboardInterrupt:
        report_status(args.health_file, queries, "stopped")
        LOG.info("Stop requested; stopping streaming queries...")
    except Exception:
        exit_state = "failed"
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
        report_status(args.health_file, queries, exit_state)
        spark.stop()


if __name__ == "__main__":
    main()
