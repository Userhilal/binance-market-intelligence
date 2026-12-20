"""Publish closed canonical candles with explicit lineage; preserve missing minutes."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

KEYS = ['symbol', 'open_time']
FIELDS = {'open': 'double', 'high': 'double', 'low': 'double', 'close': 'double',
          'base_volume': 'double', 'quote_volume': 'double', 'trade_count': 'long',
          'taker_buy_base_asset_volume': 'double', 'taker_buy_ratio': 'double'}
ORIGINS = ['historical_exchange', 'live_stream', 'exchange_backfill']


def canonical(frame, origin=None):
    columns = [F.col('symbol').cast('string'), F.col('open_time').cast('timestamp')]
    columns += [F.col(name).cast(kind).alias(name) for name, kind in FIELDS.items()]
    columns += [(F.lit(origin) if origin else F.col('data_origin')).alias('data_origin')]
    return (frame.select(*columns)
            .withColumn('close_time_exclusive', F.col('open_time') + F.expr('INTERVAL 1 MINUTE'))
            .withColumn('vwap', F.when(F.col('base_volume') > 0, F.col('quote_volume') / F.col('base_volume'))))


def ensure_valid(frame, label):
    bad = (F.col('symbol').isNull() | ~F.col('symbol').isin('BTCUSDT', 'ETHUSDT')
           | F.col('open_time').isNull() | (F.col('open_time').cast('double') % 60 != 0)
           | F.col('data_origin').isNull() | ~F.col('data_origin').isin(*ORIGINS)
           | (F.col('close_time_exclusive') > F.current_timestamp()))
    for name in FIELDS:
        value = F.col(name)
        # Zero-volume exchange candles have no defined buy ratio.
        nullable = (name == 'taker_buy_ratio')
        invalid = F.isnan(value) | value.isin(float('inf'), float('-inf'))
        if not nullable:
            invalid = invalid | value.isNull()
        else:
            invalid = invalid | (value.isNull() & (F.col('base_volume') != 0))
        bad = bad | invalid
    bad = (bad | (F.col('low') <= 0) | (F.col('low') > F.least('open', 'close'))
           | (F.col('high') < F.greatest('open', 'close')) | (F.col('base_volume') < 0)
           | (F.col('quote_volume') < 0) | (F.col('trade_count') < 0)
           | (F.col('taker_buy_base_asset_volume') < 0)
           | (F.col('taker_buy_base_asset_volume') > F.col('base_volume'))
           | (F.col('taker_buy_ratio') < 0) | (F.col('taker_buy_ratio') > 1))
    if frame.filter(bad).limit(1).count():
        raise ValueError(f'{label}: invalid, non-finite, unclosed or unsupported candle')
    if frame.groupBy(*KEYS).count().filter('count > 1').limit(1).count():
        raise ValueError(f'{label}: duplicate symbol/minute keys')


def read_recovery(spark, path):
    schema = 'symbol string, open_time string, ' + ', '.join(f'{k} {v}' for k, v in FIELDS.items())
    # Pin one bounded official REST snapshot before any lazy Spark action.
    # The controller can atomically replace the file while this frame is evaluated.
    with Path(path).open('r', encoding='utf-8') as source:
        payload = source.read(64 * 1024 * 1024 + 1)
    if len(payload) > 64 * 1024 * 1024:
        raise ValueError('Official recovery exceeds the bounded 64 MiB input limit')
    lines = [line for line in payload.splitlines() if line.strip()]
    records = spark.sparkContext.parallelize(lines, min(4, max(1, len(lines))))
    frame = canonical(spark.read.schema(schema).option('mode', 'FAILFAST').json(records), 'exchange_backfill')
    ensure_valid(frame, 'Official recovery')
    return frame


def with_recovery(spark, path, stream, keys=KEYS):
    recovery = read_recovery(spark, path)
    left, right = stream.alias('s'), recovery.alias('r')
    joined = left.join(right, keys, 'inner')
    diff = F.lit(False)
    for name in FIELDS:
        a, b = F.col('s.' + name), F.col('r.' + name)
        tolerance = F.greatest(F.lit(1e-8 if name == 'quote_volume' else 1e-10), F.abs(b) * 1e-10)
        value_diff = a != b if name == 'trade_count' else F.abs(a - b) > tolerance
        diff = diff | (a.isNull() != b.isNull()) | F.coalesce(value_diff, F.lit(False))
    conflicts = joined.filter(diff).select(*keys)
    disagreements = conflicts.count()
    # A disagreeing trade-derived candle cannot supersede the official exchange candle.
    accepted = stream.join(conflicts, keys, 'left_anti')
    result = accepted.unionByName(recovery.join(accepted.select(*keys), keys, 'left_anti'))
    summary = {'rows': {r.symbol: r['count'] for r in recovery.groupBy('symbol').count().collect()},
               'overlap': joined.count(), 'disagreements': disagreements,
               'disagreement_key_sample': [dict(symbol=r.symbol, open_time=r.open_time.isoformat()) for r in conflicts.limit(20).collect()]}
    return result, summary


def main(argv=None, session=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--historical-path', required=True)
    parser.add_argument('--stream-path', required=True)
    parser.add_argument('--output-path', required=True)
    parser.add_argument('--audit-json', type=Path, required=True)
    parser.add_argument('--recovery-file', type=Path)
    parser.add_argument('--recent-minutes', type=int)
    args = parser.parse_args(argv)
    paths = [str(Path(x).resolve()) for x in (args.historical_path, args.stream_path, args.output_path)]
    if len(set(paths)) != 3:
        parser.error('Historical, stream and output paths must be distinct')
    if args.recent_minutes is not None and args.recent_minutes < 62:
        parser.error('At least 62 recent minutes required')
    own = session is None
    spark = session or SparkSession.builder.appName('BinanceCanonicalCandles').getOrCreate()
    from delta.tables import DeltaTable
    versions = {}
    winners = None
    try:
        frames = []
        for label, path, origin in [('historical', args.historical_path, 'historical_exchange'),
                                    ('stream', args.stream_path, None)]:
            if not DeltaTable.isDeltaTable(spark, path):
                if not args.recent_minutes:
                    raise ValueError(f'Missing {label} Delta table: {path}')
                versions[label] = None
                continue
            version = int(DeltaTable.forPath(spark, path).history(1).first()['version'])
            versions[label] = version
            frame = canonical(spark.read.format('delta').option('versionAsOf', version).load(path), origin)
            if label == 'stream':
                frame = frame.filter(F.col('data_origin') == 'live_stream')
            if args.recent_minutes:
                frame = frame.filter(F.col('open_time') >= F.current_timestamp() - F.expr(f'INTERVAL {args.recent_minutes} MINUTES'))
            ensure_valid(frame, label)
            frames.append((label, frame))
        lookup = dict(frames)
        if 'stream' not in lookup:
            schema = 'symbol string, open_time timestamp, ' + ', '.join(f'{k} {v}' for k, v in FIELDS.items()) + ', data_origin string'
            stream = canonical(spark.createDataFrame([], schema))
        else:
            stream = lookup['stream']
        summary = {}
        if args.recovery_file:
            stream, summary = with_recovery(spark, args.recovery_file, stream)
        candidates = lookup['historical'].unionByName(stream) if 'historical' in lookup else stream
        if args.recent_minutes:
            candidates = candidates.filter(F.col('open_time') >= F.current_timestamp() - F.expr(f'INTERVAL {args.recent_minutes} MINUTES'))
        priority = F.when(F.col('data_origin') == 'historical_exchange', 1).when(F.col('data_origin') == 'live_stream', 2).otherwise(3)
        listing = Window.partitionBy(*KEYS)
        winners = (candidates.withColumn('source_candidates', F.count('*').over(listing))
                   .withColumn('_rank', F.row_number().over(listing.orderBy(priority)))
                   .filter('_rank = 1').drop('_rank').localCheckpoint(eager=True))
        ensure_valid(winners, 'Unified Gold')
        if not winners.limit(1).count():
            raise ValueError('No actual closed candles available; output preserved')
        order = Window.partitionBy('symbol').orderBy('open_time')
        gaps = (winners.withColumn('_previous', F.lag('open_time').over(order))
                .withColumn('_missing', F.greatest(F.lit(0), ((F.col('open_time').cast('long') - F.col('_previous').cast('long')) / 60 - 1).cast('long')))
                .groupBy('symbol').agg(F.sum('_missing').alias('missing')))
        audit = {'generated_at_utc': datetime.now(timezone.utc).isoformat(),
                 'historical_delta_version': versions.get('historical'), 'stream_delta_version': versions.get('stream'),
                 'replay_enabled': False, 'recent_minutes': args.recent_minutes,
                 'sources': [r.asDict() for r in winners.groupBy('symbol', 'data_origin').count().collect()],
                 'overlapping_keys_resolved': winners.filter('source_candidates > 1').count(),
                 'missing_minutes_preserved': {r.symbol: int(r.missing or 0) for r in gaps.collect()},
                 'recovery': summary}
        # Delta atomically commits the new snapshot; no source, checkpoint or gap is removed.
        winners.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(args.output_path)
        args.audit_json.parent.mkdir(parents=True, exist_ok=True)
        temp = args.audit_json.with_suffix('.pending')
        temp.write_text(json.dumps(audit, indent=2) + '\n', encoding='utf-8')
        temp.replace(args.audit_json)
        print(json.dumps(audit, indent=2))
    finally:
        if winners is not None:
            winners.unpersist()
        if own:
            spark.stop()


if __name__ == '__main__':
    main()
