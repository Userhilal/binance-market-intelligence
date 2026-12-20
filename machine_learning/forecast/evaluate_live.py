"""Match immutable live forecasts with subsequently closed, actual exchange minutes.

A forecast is eligible only if inference completed before the end of its target
window. Delayed forecasts remain explicitly delayed; this is not a claim of
five minutes of lead time from the moment of publication.
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from machine_learning.forecast.contract import classification_metrics


def main(argv=None, session=None, candles_frame=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--candles-path', required=True)
    p.add_argument('--ledger-path', required=True)
    p.add_argument('--output-path', required=True)
    p.add_argument('--report', type=Path, required=True)
    args = p.parse_args(argv)
    if len({Path(x).resolve() for x in (args.candles_path,args.ledger_path,args.output_path)}) != 3:
        p.error('Use distinct Delta tables')
    spark = session or (SparkSession.builder.appName('BinanceObservedLiveOutcomes')
             .config('spark.sql.session.timeZone','UTC')
             .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        if not DeltaTable.isDeltaTable(spark,args.ledger_path):
            print('LIVE_OUTCOMES_NOT_AVAILABLE: no recorded forecasts')
            return
        now = datetime.now(timezone.utc)
        source = candles_frame if candles_frame is not None else spark.read.format('delta').load(args.candles_path)
        candles = (source
                   .where(F.col('data_origin').isin('live_stream','exchange_backfill','historical_exchange'))
                   .where(F.col('open_time') + F.expr('INTERVAL 1 MINUTE') <= F.lit(now)))
        order = Window.partitionBy('symbol').orderBy('open_time')
        rows = (candles.select('symbol','open_time','close')
                .withColumn('_previous',F.lag('open_time').over(order))
                .withColumn('_previous_close',F.lag('close').over(order))
                .withColumn('_ret_sq',F.when(F.col('open_time').cast('long') - F.col('_previous').cast('long') == 60,
                                            F.pow(F.log(F.col('close')/F.col('_previous_close')),2))))
        forward = order.rowsBetween(1,5)
        complete = ((F.lead('open_time',5).over(order) == F.col('open_time')+F.expr('INTERVAL 5 MINUTES'))
                    & (F.count('_ret_sq').over(forward)==5))
        price=F.col('close').cast('decimal(20,8)')
        actual = (rows.withColumn('future_rv_5m',F.when(complete,F.sqrt(F.sum('_ret_sq').over(forward))))
                  .withColumn('future_abs_return_5m',F.when(complete,(F.abs(F.lead(price,5).over(order)-price)/price).cast('double')))
                  .where(F.col('future_rv_5m').isNotNull())
                  .select('symbol','open_time',F.col('close').alias('observed_input_close'),'future_rv_5m','future_abs_return_5m'))
        ledger = spark.read.format('delta').load(args.ledger_path)
        observed = (ledger.where((F.col('issued_at_utc')>=F.col('decision_time')) & (F.col('issued_at_utc')<F.col('outcome_due_at'))
                                & (F.col('recorded_at_utc')>=F.col('issued_at_utc')) & (F.col('recorded_at_utc')<F.col('outcome_due_at'))
                                & (F.col('outcome_due_at')<=F.lit(now)))
                    .join(actual,['symbol','open_time'])
                    .where(F.abs(F.col('close')-F.col('observed_input_close'))<=1e-8)
                    .withColumn('label',F.when(F.col('target_kind')=='realized-p90',F.col('future_rv_5m')>F.col('label_threshold'))
                                .when(F.col('target_kind')=='return-1pct',F.col('future_abs_return_5m')>=F.col('label_threshold')).cast('int'))
                    .where(F.col('label').isNotNull())
                    .withColumn('outcome_observed_at',F.lit(now)))
        if not DeltaTable.isDeltaTable(spark,args.output_path):
            observed.write.format('delta').mode('errorifexists').save(args.output_path)
        else:
            (DeltaTable.forPath(spark,args.output_path).alias('t').merge(observed.alias('s'),
             't.symbol=s.symbol AND t.open_time=s.open_time AND t.model_uid=s.model_uid AND t.target_kind=s.target_kind')
             .whenNotMatchedInsertAll().execute())
        outcomes=spark.read.format('delta').load(args.output_path)
        actual=F.col('label')==1
        predicted=F.col('predict_high_volatility')
        groups=outcomes.groupBy('model_uid','target_kind','symbol').agg(
            F.count('*').alias('rows'),F.sum(actual.cast('long')).alias('positives'),
            F.sum((actual & predicted).cast('long')).alias('tp'),F.sum((~actual & predicted).cast('long')).alias('fp'),
            F.sum((actual & ~predicted).cast('long')).alias('fn'),
            F.avg(F.pow(F.col('probability_high_volatility')-F.col('label'),2)).alias('brier'),
            F.avg(F.col('issued_at_utc').cast('double')-F.col('decision_time').cast('double')).alias('mean_inference_delay_seconds'))
        report={'generated_at':now.isoformat(),'status':'observed_outcomes' if not outcomes.isEmpty() else 'no_matched_outcomes',
                'ledger_rows':ledger.count(),'outcome_rows':outcomes.count(),
                'groups':[classification_metrics(r.asDict()) for r in groups.collect()],
                'note':'Missing, revised-input or incomplete windows are not labeled. Delayed inference is not full five-minute lead time.'}
        args.report.parent.mkdir(parents=True,exist_ok=True)
        temp=args.report.with_suffix('.tmp'); temp.write_text(json.dumps(report,indent=2,allow_nan=False)+'\n',encoding='utf-8'); temp.replace(args.report)
        print(json.dumps(report,allow_nan=False))
    finally:
        if session is None:
            spark.stop()


if __name__=='__main__':
    main()
