"""Isolated watermark experiment, prepared, never run beside Live. Nothing of the live is reused.

Isolation: its own Kafka input and alert topics, its own Bronze/Silver/Gold tables and
checkpoints under lakehouse/experiments/<tag>/, its own producer environment, health
and stop files. No --forecast-inline (the RF ledger paths are fixed) and no
--inline-snapshot (the dashboards keep showing the real live). Live checkpoints, tables,
topics and the 2-minute live watermark are untouched; the experiment's own data are kept.

  run      : python diagnostics/watermark_experiment.py run --delay "30 seconds" --seconds 2400
  measure  : python diagnostics/watermark_experiment.py measure --tag wm-30s   (or --control)
`measure` reports, per committed candle, commit time - candle close, from the Delta history.
"""
import argparse
import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / '.delivery'
LAKE, WORK = '/home/jovyan/lakehouse', '/home/jovyan/work'
LIVE_CANDLES = LAKE + '/gold/binance_candles_1m_v3'


def compose(*args):
    state = json.loads((LOCAL / 'state.json').read_text(encoding='utf-8'))
    return ['docker', 'compose', '--project-directory', str(ROOT), '--env-file', str(LOCAL / '.env'),
            '-f', str(ROOT / 'compose.release.yml'), '-p', state['project'], *args]


def tag_for(delay):
    return 'wm-' + re.sub(r'[^0-9a-z]+', '', delay.lower().replace('seconds', 's').replace('minutes', 'm'))


def run(a):
    session = json.loads((LOCAL / 'live-session.json').read_text(encoding='utf-8'))
    if session.get('state') in ('starting', 'running'):
        sys.exit('Live is running: stop it with StopLive first (one Spark application only).')
    subprocess.run(compose('exec', '-T', 'spark', 'python', 'streaming/scripts/request_phase6_stop.py', '--require-idle'), check=True)
    tag = tag_for(a.delay)
    base, folder = f'{LAKE}/experiments/{tag}', LOCAL / 'experiments' / tag
    folder.mkdir(parents=True, exist_ok=True)
    topic, alerts = f'binance.trades.experiment.{tag}.v1', f'binance.anomalies.experiment.{tag}.v1'
    for name in (topic, alerts):
        subprocess.run(compose('exec', '-T', 'kafka', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:19092',
                               '--create', '--if-not-exists', '--topic', name, '--partitions', '2', '--replication-factor', '1'), check=True)
    env = [line for line in (LOCAL / 'producer.env').read_text(encoding='utf-8').splitlines() if not line.startswith('KAFKA_TOPIC_REALTIME=')]
    (folder / 'producer.env').write_text('\n'.join(env + [f'KAFKA_TOPIC_REALTIME={topic}']) + '\n', encoding='utf-8')
    paths = []
    for layer, name in (('bronze', 'trades'), ('silver', 'trades'), ('gold-candles', 'candles'), ('gold-scores', 'scores'), ('gold-alerts', 'alerts')):
        paths += [f'--{layer}-path', f'{base}/{layer}_{name}']
    for layer in ('bronze', 'silver', 'gold'):
        paths += [f'--{layer}-checkpoint', f'{base}/checkpoints/{layer}']
    driver_cmd = compose('exec', '-T', 'spark', 'bash', 'scripts/spark_batch.sh', 'streaming/spark/03_run_phase6_pipeline.py', *paths,
                         '--input-topic', topic, '--alert-topic', alerts, '--watermark-delay', a.delay, '--starting-offsets', 'latest',
                         '--trigger-seconds', '10', '--run-seconds', str(a.seconds + 600), '--disable-sql-codegen',
                         '--historical-feature-path', LAKE + '/silver/market_features', '--recovery-file', WORK + '/data/raw/recovery.jsonl',
                         '--health-file', f'{WORK}/.delivery/experiments/{tag}/stream-health.json')
    record = dict(started_at_utc=datetime.now(timezone.utc).isoformat(), delay=a.delay, seconds=a.seconds, tag=tag,
                  topics=[topic, alerts], lake=base, driver=driver_cmd[driver_cmd.index('exec'):])
    (folder / 'run.json').write_text(json.dumps(record, indent=2) + '\n', encoding='utf-8')
    with (folder / 'stream.log').open('wb') as log:
        driver = subprocess.Popen(driver_cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    time.sleep(120)  # let the three queries start before trades arrive
    stop = folder / 'stop.request'
    with (folder / 'producer.log').open('wb') as log:
        producer = subprocess.Popen([sys.executable, 'streaming/producer/binance_trade_producer.py', '--env-file', str(folder / 'producer.env'),
                                     '--duration-seconds', str(a.seconds), '--stop-file', str(stop),
                                     '--health-file', str(folder / 'producer-health.json')], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    try:
        producer.wait()
        subprocess.run(compose('exec', '-T', 'spark', 'python', 'streaming/scripts/request_phase6_stop.py', '--wait-seconds', '180'))
        driver.wait(timeout=300)
    finally:
        if producer.poll() is None:
            stop.touch(); producer.wait(timeout=120)
    print('Experiment finished; data kept under', base)


MEASURE = r'''
import json, sys
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
path, since, until = sys.argv[1], sys.argv[2], sys.argv[3]
spark = SparkSession.builder.getOrCreate(); spark.sparkContext.setLogLevel("ERROR")
history = DeltaTable.forPath(spark, path).history().where(f"timestamp >= '{since}' AND timestamp <= '{until}'").select("version", "timestamp").collect()
ages, seen = [], set()
for h in sorted(history, key=lambda r: r.version):
    rows = (spark.read.format("delta").option("versionAsOf", h.version).load(path)
            .where(F.col("data_origin") == "live_stream").where(F.col("open_time") >= F.lit(since) - F.expr("INTERVAL 10 MINUTES"))
            .select("symbol", "open_time").collect())
    for r in rows:
        if (r.symbol, r.open_time) not in seen:
            seen.add((r.symbol, r.open_time))
            if h.version != history[0].version or len(history) == 1:
                ages.append((h.timestamp - r.open_time).total_seconds() - 60)
ages.sort()
q = lambda p: round(ages[int(p * (len(ages) - 1))], 1) if ages else None
print("CANDLE_COMMIT_AGE", json.dumps(dict(path=path, since=since, until=until, candles=len(ages), median=q(.5), p95=q(.95), max=q(1))))
'''


def measure(a):
    path = LIVE_CANDLES if a.control else f'{LAKE}/experiments/{a.tag}/gold-candles_candles'
    script = ROOT / 'diagnostics' / '_measure_commit_age.py'
    script.write_text(MEASURE, encoding='utf-8')
    try:
        subprocess.run(compose('exec', '-T', 'spark', 'bash', 'scripts/spark_batch.sh', 'diagnostics/_measure_commit_age.py',
                               path, a.since, a.until), check=True)
    finally:
        script.unlink()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='action', required=True)
    r = sub.add_parser('run'); r.add_argument('--delay', required=True); r.add_argument('--seconds', type=int, default=2400)
    m = sub.add_parser('measure'); m.add_argument('--tag'); m.add_argument('--control', action='store_true')
    m.add_argument('--since', required=True); m.add_argument('--until', required=True)
    a = p.parse_args()
    run(a) if a.action == 'run' else measure(a)


if __name__ == '__main__':
    main()
