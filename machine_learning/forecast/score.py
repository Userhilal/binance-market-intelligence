#!/usr/bin/env python3
"""Score actual finalized live candles (or explicitly named replay) without future inputs."""
import argparse
import json
import sys
import time
from pathlib import Path
from datetime import datetime, timedelta, timezone

from delta.tables import DeltaTable

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from machine_learning.forecast.volatility import FEATURES, add_features, valid_features
from machine_learning.forecast.contract import DEFAULT_TARGET, TARGETS, RETURN_TARGET


def release_checkpoint(frame):
    """Free a localCheckpoint after its last use.

    DataFrame.unpersist() leaves the checkpointed RDD persisted (measured on
    Spark 4.0: it is freed only when the JVM later collects it). Unpersist the
    RDD behind the plan instead; fall back to unpersist() if that is unavailable.
    """
    try:
        frame._jdf.queryExecution().analyzed().rdd().unpersist(False)
    except Exception:  # internal API: never let a release break a batch
        frame.unpersist()


def empty_snapshot(spark, path):
    schema = ("symbol string, open_time timestamp, decision_time timestamp, "
        "target_end_time timestamp, outcome_due_at timestamp, data_origin string, close double, "
        "probability_high_volatility double, target_kind string, predict_high_volatility boolean, "
        "label_threshold double, issued_at_utc timestamp, model_uid string, recorded_at_utc timestamp")
    (spark.createDataFrame([], schema).write.format("delta").mode("overwrite")
        .option("overwriteSchema","true").save(path))


def main(argv=None, session=None, candles_frame=None, model_instance=None, model_cache=None, published=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles-path",required=True)
    p.add_argument("--model-path",required=True)
    p.add_argument("--metrics",type=Path,required=True)
    p.add_argument("--output-path",required=True)
    p.add_argument("--origin",choices=("live_stream","historical_replay","exchange_backfill"),default="live_stream")
    p.add_argument("--ledger-path", help="Append-only prospective forecast ledger (live only)")
    p.add_argument("--last-minutes",type=int,default=240)
    args=p.parse_args(argv)
    if args.last_minutes<61 or Path(args.output_path).resolve() in {
            Path(args.candles_path).resolve(), Path(args.model_path).resolve()}:
        p.error("Use a separate output and request at least 61 minutes of input.")
    if args.ledger_path and (args.origin != "live_stream" or Path(args.ledger_path).resolve() in {Path(x).resolve() for x in (args.output_path,args.candles_path,args.model_path)}):
        p.error("Ledger must be distinct and live-only")
    meta=json.loads(args.metrics.read_text(encoding="utf-8"))
    kind = meta.get("target_kind", DEFAULT_TARGET)
    if meta["features"]!=FEATURES or kind not in TARGETS:
        raise ValueError("The saved forecast feature contract differs.")
    spark=session or (SparkSession.builder.appName("BinanceForecastCurrentMinutes")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cached = None
    eligible = None
    stage_clock = time.monotonic()
    def measured(stage):
        nonlocal stage_clock
        clock = time.monotonic()
        print("FORECAST_STAGE_TIMING",json.dumps(dict(stage=stage,ended_at_utc=datetime.now(timezone.utc).isoformat(),seconds=round(clock-stage_clock,3))),flush=True)
        stage_clock = clock
    try:
        candles=candles_frame if candles_frame is not None else spark.read.format("delta").load(args.candles_path)
        context = [args.origin] if args.origin != "live_stream" else ["live_stream", "exchange_backfill", "historical_exchange", "historical_bootstrap"]
        candles=candles.filter(F.col("data_origin").isin(context))
        latest=candles.filter(F.col("data_origin")==args.origin).agg(F.max(F.col("open_time").cast("long"))).first()[0]
        recent = candles.limit(0) if latest is None else candles.filter(
            F.col("open_time").cast("long") >= latest - (args.last_minutes - 1) * 60)
        # An expired catch-up batch cannot become prospective. Avoid loading the
        # RF and running ledger jobs for it, but clear the latest view so stale
        # forecasts cannot survive this gap. The durable ledger is preserved.
        # open_time + one closed candle minute + five target minutes = open_time + six.
        if args.origin == "live_stream" and recent.where(
                (F.col("data_origin") == "live_stream")
                & (F.col("open_time") + F.expr("INTERVAL 6 MINUTES") > F.current_timestamp())).isEmpty():
            empty_snapshot(spark,args.output_path)
            print("FORECAST_NOT_AVAILABLE: all trade-derived candidates already passed their five-minute deadline; RF load skipped.")
            print("BINANCE_FORECAST_SNAPSHOT",0,args.origin)
            return 0
        inputs=valid_features(add_features(recent)).filter(F.col("data_origin")==args.origin)
        threshold=float(meta["prediction_threshold_selected_on_validation"])
        measured("input_window")
        model=model_instance
        if model is None and model_cache is not None:model=model_cache.get(args.model_path)
        if model is None:model=PipelineModel.load(args.model_path)
        if meta.get("model_uid") != model.uid:
            raise ValueError("The loaded model and forecast metrics come from different training runs.")
        if model_cache is not None:model_cache[args.model_path]=model
        measured("model_ready")
        scored=(model.transform(inputs)
            .select("symbol","open_time","decision_time","target_end_time","outcome_due_at","data_origin","close",
                    vector_to_array("probability")[1].alias("probability_high_volatility"))
            .withColumn("target_kind", F.lit(kind))
            .withColumn("predict_high_volatility",F.col("probability_high_volatility")>=threshold))
        if args.origin == "live_stream":
            target_key = "fixed_abs_return_5m" if kind == RETURN_TARGET else "future_rv_p90"
            limits = [(symbol, float(values[target_key])) for symbol, values in meta["thresholds_training_only"].items()]
            if {s for s, _ in limits} != {"BTCUSDT", "ETHUSDT"}:
                raise ValueError("Missing per-symbol training target thresholds")
            levels = spark.createDataFrame(limits, "symbol string, label_threshold double")
            scored = scored.join(F.broadcast(levels), "symbol")
            # Materialize predictions first, so the timestamp cannot predate model computation.
            cached = scored.where(F.col("outcome_due_at") > F.current_timestamp()).persist()
            available = cached.agg(F.count("*").alias("rows"),
                F.max(F.col("outcome_due_at").cast("double")).alias("last_due_epoch"),
                F.min("open_time").alias("first_open")).first()
            measured("inference_materialized")
            scored = cached
            # This is inference completion, not the time the dashboard receives it.
            issued = datetime.now(timezone.utc)
            if not available.rows or available.last_due_epoch <= issued.timestamp():
                empty_snapshot(spark,args.output_path)
                print("FORECAST_NOT_AVAILABLE: no unexpired inference remains; ledger writes skipped.")
                print("BINANCE_FORECAST_SNAPSHOT",0,args.origin)
                return 0
            scored = (scored.withColumn("issued_at_utc", F.lit(issued))
                      .withColumn("model_uid", F.lit(model.uid))
                      .withColumn("recorded_at_utc", F.lit(None).cast("timestamp"))
                      .where((F.col("decision_time") <= F.lit(issued)) & (F.col("outcome_due_at") > F.lit(issued))))
            if args.ledger_path:
                if not DeltaTable.isDeltaTable(spark, args.ledger_path):
                    scored.write.format("delta").mode("errorifexists").save(args.ledger_path)
                else:
                    # A matching ledger row has the same open_time, hence >= the batch minimum:
                    # the extra bound only lets Delta skip older files (statistics on open_time).
                    first_open = available.first_open.strftime("%Y-%m-%d %H:%M:%S")
                    (DeltaTable.forPath(spark, args.ledger_path).alias("t").merge(scored.alias("s"),
                     "t.symbol=s.symbol AND t.open_time=s.open_time AND t.model_uid=s.model_uid AND t.target_kind=s.target_kind"
                     f" AND t.open_time >= TIMESTAMP '{first_open}'")
                     .whenNotMatchedInsertAll().execute())
                # Finalize a conservative durable-recording timestamp only after the
                # insert commit. Interrupted writes cannot be backdated on restart.
                measured("ledger_insert_committed")
                recorded = datetime.now(timezone.utc)
                delta_ledger = DeltaTable.forPath(spark, args.ledger_path)
                delta_ledger.update(F.col("recorded_at_utc").isNull(), {"recorded_at_utc": F.lit(recorded)})
                measured("ledger_recording_committed")
                # The earliest recorded issue is authoritative on retries. Read it back.
                # outcome_due_at = open_time + 6 min, so an unexpired row has open_time > recorded - 6 min.
                # The wider 7-minute bound is redundant with the filters below; it only prunes old files.
                scored = (spark.read.format("delta").load(args.ledger_path)
                          .where(F.col("open_time") > F.lit(recorded - timedelta(minutes=7)))
                          .where((F.col("model_uid")==model.uid) & (F.col("target_kind")==kind)
                                 & (F.col("recorded_at_utc") < F.col("outcome_due_at"))
                                 & (F.col("outcome_due_at") > F.lit(recorded))))
                valid_keys = inputs.select("symbol", "open_time", "close")
                scored = scored.join(valid_keys, ["symbol", "open_time", "close"], "left_semi")
            else:
                scored = scored.withColumn("recorded_at_utc", F.lit(issued))
        # Commit even an empty snapshot so earlier forecasts cannot survive a gap.
        # Pin the few eligible rows once: the commit and the dashboard then show identical values.
        eligible = scored.localCheckpoint(eager=True)
        eligible.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(args.output_path)
        rows = [r.asDict() for r in eligible.collect()]
        count = len(rows)
        if published is not None:
            published.extend(rows)
        if not count:
            print("FORECAST_NOT_AVAILABLE: no eligible forecast remains; inspect candle continuity, source provenance, inference delay and the five-minute deadline.")
        measured("latest_snapshot_committed")
        print("BINANCE_FORECAST_SNAPSHOT",count,args.origin)
        return count
    finally:
        # The reused live session keeps a local checkpoint until it is released:
        # free both after their last use (rows already collected), even on error.
        if eligible is not None:
            release_checkpoint(eligible)
        if cached is not None:
            cached.unpersist()
        if session is None:
            spark.stop()

if __name__=="__main__":
    main()
