"""Run bounded convergence, live scoring, actual outcomes and atomic snapshot in one Spark driver."""
import argparse
import sys
from importlib import import_module
from pathlib import Path

from pyspark.sql import SparkSession

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
LAKE='/home/jovyan/lakehouse'
MON=ROOT/'monitoring'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--recent-minutes',type=int,default=1200)
    p.add_argument('--recovery-file',type=Path)
    p.add_argument('--artifact-tag', choices=('v1', 'return-1pct-v1'), default='return-1pct-v1')
    p.add_argument('--metrics', type=Path)
    args=p.parse_args()
    if args.recent_minutes<62: p.error('Need at least 62 minutes of context')
    spark=(SparkSession.builder.appName('BinanceConsolidatedLiveCycle')
           .config('spark.sql.session.timeZone','UTC')
           .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
           .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    tag=args.artifact_tag
    recent=f'{LAKE}/gold/binance_unified_recent_v1'; forecast=f'{LAKE}/gold/binance_volatility_forecast_live_{tag}'
    ledger=f'{LAKE}/gold/binance_volatility_forecast_ledger_{tag}'; outcomes=f'{LAKE}/gold/binance_volatility_outcomes_{tag}'
    model=f'{LAKE}/models/volatility-rf-{tag}'; metrics=str(args.metrics or MON/('forecast-metrics-return-1pct-v1.json' if tag == 'return-1pct-v1' else 'forecast-metrics.json'))
    audit=str(MON/'convergence-recent.json'); report=str(MON/f'live-outcomes-{tag}.json')
    try:
        converge=['--historical-path',f'{LAKE}/silver/market_features','--stream-path',f'{LAKE}/gold/binance_candles_1m_v3',
                  '--output-path',recent,'--audit-json',audit,'--recent-minutes',str(args.recent_minutes)]
        if args.recovery_file: converge+=['--recovery-file',str(args.recovery_file)]
        import_module('analytics.lakehouse.04_publish_unified_candles').main(converge,session=spark)
        import_module('machine_learning.forecast.score').main(['--candles-path',recent,'--model-path',model,'--metrics',metrics,
            '--output-path',forecast,'--ledger-path',ledger],session=spark)
        # Publish current scores first, then evaluate outcomes. The next refresh will include them.
        import_module('monitoring.export_snapshot').main(['--candles',recent,'--scores',f'{LAKE}/gold/binance_anomaly_scores_v3',
            '--alerts',f'{LAKE}/gold/binance_anomaly_alerts_v3','--holdout-predictions',f'{LAKE}/gold/binance_volatility_holdout_{tag}',
            '--forward-predictions',forecast,'--outcomes',outcomes,'--metrics',metrics,'--convergence-audit',audit,
            '--live-outcome-report',report,'--output',str(MON/'snapshot.json')],session=spark)
        import_module('machine_learning.forecast.evaluate_live').main(['--candles-path',recent,'--ledger-path',ledger,
            '--output-path',outcomes,'--report',report],session=spark)
    finally:
        spark.stop()

if __name__=='__main__': main()
