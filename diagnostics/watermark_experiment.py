"""Isolated watermark experiment. Never runs beside Live: it refuses while Live or any Phase 6 driver runs.

Isolation: its own Kafka input and alert topics; its own Bronze/Silver/Gold, forecast,
ledger and outcome tables and checkpoints under lakehouse/experiments/<tag>/; its own
snapshot, health, producer environment and stop file under .delivery/experiments/<tag>/.
Models, target, thresholds, features and acceptance criteria are the live ones (read only).
Live tables, checkpoints, topics and the live 2-minute watermark are never touched.

  live    : real trades, forecasts and snapshots with the given watermark, monitored like Live
            python diagnostics/watermark_experiment.py live --delay "30 seconds" --seconds 2700
  replay  : the SAME recorded trades (topic of a live run) with another watermark, no forecast
            python diagnostics/watermark_experiment.py replay --source wm-30s --delay "2 minutes"
  compare : Silver ground truth vs Gold candles of both runs, OHLCV and score differences
            python diagnostics/watermark_experiment.py compare --a wm-30s --b replay-wm-2m-of-wm-30s
"""
import argparse
import importlib.util
import json
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / '.delivery'
LAKE, WORK = '/home/jovyan/lakehouse', '/home/jovyan/work'
PIPELINE = 'streaming/spark/03_run_phase6_pipeline.py'


def utc():
    return datetime.now(timezone.utc).isoformat()


def compose(*args):
    state = json.loads((LOCAL / 'state.json').read_text(encoding='utf-8'))
    return ['docker', 'compose', '--project-directory', str(ROOT), '--env-file', str(LOCAL / '.env'),
            '-f', str(ROOT / 'compose.release.yml'), '-p', state['project'], *args]


def tag_for(delay):
    return 'wm-' + re.sub(r'[^0-9a-z]+', '', delay.lower().replace('seconds', 's').replace('minutes', 'm'))


def read_json(path):
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None


def save(path, value):
    pending = path.with_suffix('.pending')
    pending.write_text(json.dumps(value, indent=2, default=str) + '\n', encoding='utf-8')
    pending.replace(path)


def require_idle():
    session = read_json(LOCAL / 'live-session.json') or {}
    if session.get('state') in ('starting', 'running'):
        sys.exit('Live is running: stop it with StopLive first (one Spark application only).')
    subprocess.run(compose('exec', '-T', 'spark', 'python', 'streaming/scripts/request_phase6_stop.py', '--require-idle'), check=True)


def topics(*names):
    for name in names:
        subprocess.run(compose('exec', '-T', 'kafka', '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:19092',
                               '--create', '--if-not-exists', '--topic', name, '--partitions', '2', '--replication-factor', '1'),
                       check=True, stdout=subprocess.DEVNULL)


def pipeline_args(tag, delay, topic):
    base = f'{LAKE}/experiments/{tag}'
    out = []
    for layer, name in (('bronze', 'trades'), ('silver', 'trades'), ('gold-candles', 'candles'), ('gold-scores', 'scores'), ('gold-alerts', 'alerts')):
        out += [f'--{layer}-path', f'{base}/{layer}_{name}']
    for layer in ('bronze', 'silver', 'gold'):
        out += [f'--{layer}-checkpoint', f'{base}/checkpoints/{layer}']
    return out + ['--input-topic', topic, '--alert-topic', f'binance.anomalies.experiment.{tag}.v1', '--watermark-delay', delay,
                  '--trigger-seconds', '10', '--disable-sql-codegen', '--historical-feature-path', LAKE + '/silver/market_features',
                  '--recovery-file', WORK + '/data/raw/recovery.jsonl',
                  '--health-file', f'{WORK}/.delivery/experiments/{tag}/stream-health.json']


def storage_sample(out):
    probe = ('A=$(curl -s http://127.0.0.1:4040/api/v1/applications | python3 -c "import sys,json;print(json.load(sys.stdin)[0][\'id\'])");'
             ' curl -s http://127.0.0.1:4040/api/v1/applications/$A/storage/rdd')
    try:
        rdds = json.loads(subprocess.check_output(['docker', 'exec', 'bmi-rc1-validation-20261220-spark-1', 'sh', '-c', probe], timeout=30))
        maps = [r for r in rdds if r['name'].startswith('MapPartitionsRDD')]
        with out.open('a', encoding='utf-8') as f:
            f.write(json.dumps(dict(t=datetime.now(timezone.utc).strftime('%H:%M:%S'), total=len(rdds), map_partitions=len(maps),
                                    bytes=sum(r['memoryUsed'] + r['diskUsed'] for r in rdds))) + '\n')
    except (subprocess.SubprocessError, OSError, ValueError, IndexError, KeyError):
        pass


def docker_stats(out):
    try:
        lines = subprocess.check_output(['docker', 'stats', '--no-stream', '--format', '{{json .}}'], text=True, timeout=60).splitlines()
        with out.open('a', encoding='utf-8') as f:
            f.write(json.dumps(dict(timestamp=utc(), containers=[json.loads(x) for x in lines])) + '\n')
    except (subprocess.SubprocessError, OSError, ValueError):
        pass


def live(a):
    """Real-time run, monitored like the Live controller: publications, checks, resources."""
    require_idle()
    tag = tag_for(a.delay)
    folder = LOCAL / 'experiments' / tag
    if folder.exists() and any(folder.glob('publication-*.json')):
        sys.exit(f'{folder} already holds a run; choose another delay or keep it.')
    folder.mkdir(parents=True, exist_ok=True)
    topic = f'binance.trades.experiment.{tag}.v1'
    topics(topic, f'binance.anomalies.experiment.{tag}.v1')
    env = [x for x in (LOCAL / 'producer.env').read_text(encoding='utf-8').splitlines() if not x.startswith('KAFKA_TOPIC_REALTIME=')]
    (folder / 'producer.env').write_text('\n'.join(env + [f'KAFKA_TOPIC_REALTIME={topic}']) + '\n', encoding='utf-8')
    cmd = compose('exec', '-T', 'spark', 'bash', 'scripts/spark_batch.sh', PIPELINE, *pipeline_args(tag, a.delay, topic),
                  '--starting-offsets', 'earliest', '--run-seconds', str(a.seconds + 300), '--forecast-inline', '--inline-snapshot',
                  '--isolated-output-root', f'{LAKE}/experiments/{tag}/outputs', '--isolated-files-dir', f'{WORK}/.delivery/experiments/{tag}')
    save(folder / 'run.json', dict(started_at_utc=utc(), mode='live', delay=a.delay, seconds=a.seconds, topic=topic, argv=cmd[cmd.index('exec'):]))
    spec = importlib.util.spec_from_file_location('verify_acceptance', ROOT / 'tests/verify_live_acceptance.py')
    spec_manage = importlib.util.spec_from_file_location('release_manage', ROOT / 'delivery/manage.py')
    sys.path.insert(0, str(ROOT / 'delivery'))
    manage = importlib.util.module_from_spec(spec_manage); spec_manage.loader.exec_module(manage)
    context = manage.ContextRecovery(folder / 'recovery.log', folder / 'context-health.json', ROOT / 'data/raw/recovery.jsonl')
    driver_log = (folder / 'stream.log').open('wb')
    driver = subprocess.Popen(cmd, cwd=ROOT, stdout=driver_log, stderr=subprocess.STDOUT)
    health, snapshot = folder / 'stream-health.json', folder / 'snapshot.json'
    launched = time.time()
    while True:  # wait for the three queries
        h = read_json(health) or {}
        if driver.poll() is not None:
            sys.exit('Experiment driver exited before startup; see ' + str(folder / 'stream.log'))
        if health.exists() and health.stat().st_mtime >= launched and h.get('state') == 'running' and len(h.get('queries', {})) == 3:
            break
        context.poll(); time.sleep(5)
    stop = folder / 'stop.request'
    producer_log = (folder / 'producer.log').open('wb')
    producer = subprocess.Popen([sys.executable, 'streaming/producer/binance_trade_producer.py', '--env-file', str(folder / 'producer.env'),
                                 '--duration-seconds', str(a.seconds), '--stop-file', str(stop), '--log-every', '2000',
                                 '--health-file', str(folder / 'producer-health.json')], cwd=ROOT, stdout=producer_log, stderr=subprocess.STDOUT)
    checks = dict(first_pass_utc=None, counts={}, failure_causes={})

    def check(kind, report):
        phase = 'established' if checks['first_pass_utc'] else 'startup'
        code = subprocess.run([sys.executable, 'tests/verify_live_acceptance.py', '--snapshot', str(folder / 'pinned-snapshot.json'),
                               '--health', str(health), '--report', str(report), '--kind', kind, '--phase', phase],
                              cwd=ROOT, stdout=subprocess.DEVNULL).returncode
        slot = checks['counts'].setdefault(f'{kind}/{phase}', dict(checks=0, passed=0, failed=0))
        slot['checks'] += 1; slot['passed' if code == 0 else 'failed'] += 1
        for cause in (read_json(report) or {}).get('failures', []):
            causes = checks['failure_causes'].setdefault(phase, {}); causes[cause] = causes.get(cause, 0) + 1
        if code == 0 and not checks['first_pass_utc']:
            checks['first_pass_utc'] = utc()
        save(folder / 'checks-summary.json', checks)

    publication = periodic = 0; last = None; next_check = next_sample = time.monotonic() + 60
    try:
        while producer.poll() is None:
            if driver.poll() is not None:
                raise RuntimeError('Experiment driver stopped during observation')
            context.poll()
            if snapshot.exists() and snapshot.stat().st_mtime_ns != last and snapshot.stat().st_mtime >= launched:
                last = snapshot.stat().st_mtime_ns
                view = read_json(snapshot)
                if view:
                    shutil.copyfile(snapshot, folder / 'pinned-snapshot.json')
                    publication += 1; published = utc()
                    check('publication', folder / f'gate-{publication}.json')
                    rows = lambda k: (view.get(k) or {}).get('rows', [])
                    save(folder / f'publication-{publication}.json', dict(
                        published_at_utc=published, generated_at_utc=view['generated_at'], candle_view=view.get('candle_view'),
                        rows={k: len(rows(k)) for k in ('candles', 'scores', 'alerts', 'forecasts', 'outcomes')}, forecasts=rows('forecasts'),
                        latest_live={k: {s: max([r.get('decision_time', r['open_time']) for r in rows(k) if r['symbol'] == s and r['data_origin'] == 'live_stream'], default=None)
                                         for s in ('BTCUSDT', 'ETHUSDT')} for k in ('candles', 'scores', 'forecasts', 'outcomes')}))
            if time.monotonic() >= next_check and (folder / 'pinned-snapshot.json').exists():
                next_check = time.monotonic() + 60; periodic += 1
                check('periodic', folder / f'check-{periodic}.json')
                save(folder / f'health-sample-{periodic}.json', read_json(health))
            if time.monotonic() >= next_sample:
                next_sample = time.monotonic() + 60
                storage_sample(folder / 'spark-storage.jsonl'); docker_stats(folder / 'docker-stats.jsonl')
            time.sleep(2)
    finally:
        context.close()
        if producer.poll() is None:
            stop.touch(); producer.wait(timeout=120)
        driver.wait(timeout=900)  # bounded by --run-seconds; stops itself with checkpoints retained
        driver_log.close(); producer_log.close()
        save(folder / 'run-end.json', dict(ended_at_utc=utc(), publications=publication, periodic_checks=periodic,
                                           producer_exit=producer.returncode, driver_exit=driver.returncode))
    print('Experiment live run finished:', folder)


def replay(a):
    """Same recorded trades, another watermark: no forecast, no snapshot, fast catch-up."""
    require_idle()
    source = json.loads((LOCAL / 'experiments' / a.source / 'run.json').read_text(encoding='utf-8'))
    tag = f'replay-{tag_for(a.delay)}-of-{a.source}'
    folder = LOCAL / 'experiments' / tag
    folder.mkdir(parents=True, exist_ok=True)
    topics(f'binance.anomalies.experiment.{tag}.v1')
    cmd = compose('exec', '-T', 'spark', 'bash', 'scripts/spark_batch.sh', PIPELINE, *pipeline_args(tag, a.delay, source['topic']),
                  '--starting-offsets', 'earliest', '--available-now', '--max-offsets-per-trigger', str(a.max_offsets))
    save(folder / 'run.json', dict(started_at_utc=utc(), mode='replay', delay=a.delay, source=a.source, topic=source['topic'], argv=cmd[cmd.index('exec'):]))
    with (folder / 'stream.log').open('wb') as log:
        code = subprocess.run(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT).returncode
    save(folder / 'run-end.json', dict(ended_at_utc=utc(), exit_code=code))
    print('Replay finished with exit', code, ':', folder)
    return code


COMPARE = r'''
import json, sys
from pyspark.sql import SparkSession, functions as F
a, b = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.getOrCreate(); spark.sparkContext.setLogLevel("ERROR")
base = "/home/jovyan/lakehouse/experiments/"
def silver_truth(tag):
    s = spark.read.format("delta").load(base + tag + "/silver_trades")
    return (s.groupBy("symbol", F.date_trunc("minute", "trade_timestamp_utc").alias("open_time"))
             .agg(F.count("*").alias("trades"), F.sum("quantity_decimal").cast("double").alias("volume"),
                  F.min("trade_timestamp_utc").alias("first_trade"), F.max("trade_timestamp_utc").alias("last_trade")))
def candles(tag):
    return spark.read.format("delta").load(base + tag + "/gold-candles_candles").where("data_origin = 'live_stream'")
out = {}
for tag in (a, b):
    truth, gold = silver_truth(tag), candles(tag)
    cols = gold.columns
    cnt = next(c for c in ("trade_count", "trades", "number_of_trades") if c in cols)
    vol = next(c for c in ("volume", "base_volume") if c in cols)
    # Minutes fully inside the run: drop the first and last minute of the recorded trades.
    bounds = truth.agg(F.min("open_time").alias("lo"), F.max("open_time").alias("hi")).first()
    inner = truth.where((F.col("open_time") > F.lit(bounds.lo)) & (F.col("open_time") < F.lit(bounds.hi)))
    j = inner.join(gold.select("symbol", "open_time", F.col(cnt).alias("g_trades"), F.col(vol).cast("double").alias("g_volume")), ["symbol", "open_time"], "left")
    r = j.agg(F.count("*").alias("minutes"), F.sum(F.col("g_trades").isNull().cast("int")).alias("missing_candles"),
              F.sum(((F.col("g_trades").isNotNull()) & (F.col("g_trades") < F.col("trades"))).cast("int")).alias("incomplete_candles"),
              F.sum(F.when(F.col("g_trades").isNotNull(), F.col("trades") - F.col("g_trades")).otherwise(0)).alias("trades_missing_from_candles"),
              F.sum("trades").alias("silver_trades")).first().asDict()
    r["columns"] = cols
    out[tag] = r
ga, gb = candles(a), candles(b)
fields = [c for c in ("open", "high", "low", "close", "volume", "quote_volume", "trade_count") if c in ga.columns and c in gb.columns]
both = ga.select("symbol", "open_time", *[F.col(c).alias("a_" + c) for c in fields]).join(
       gb.select("symbol", "open_time", *[F.col(c).alias("b_" + c) for c in fields]), ["symbol", "open_time"], "full")
diff = both.agg(F.count("*").alias("keys"), F.sum(F.col("a_" + fields[0]).isNull().cast("int")).alias("only_in_b"),
                F.sum(F.col("b_" + fields[0]).isNull().cast("int")).alias("only_in_a"),
                *[F.sum((F.col("a_" + c) != F.col("b_" + c)).cast("int")).alias("diff_" + c) for c in fields]).first().asDict()
sa = spark.read.format("delta").load(base + a + "/gold-scores_scores"); sb = spark.read.format("delta").load(base + b + "/gold-scores_scores")
num = [c for c, t in sa.dtypes if t in ("double", "float", "boolean") and c in sb.columns]
sj = sa.select("symbol", "open_time", *[F.col(c).alias("a_" + c) for c in num]).join(sb.select("symbol", "open_time", *[F.col(c).alias("b_" + c) for c in num]), ["symbol", "open_time"], "inner")
scores = sj.agg(F.count("*").alias("common_scores"), *[F.sum((F.col("a_" + c) != F.col("b_" + c)).cast("int")).alias("diff_" + c) for c in num]).first().asDict()
scores["only_a"] = sa.join(sb, ["symbol", "open_time"], "left_anti").count(); scores["only_b"] = sb.join(sa, ["symbol", "open_time"], "left_anti").count()
print("WATERMARK_COMPARE", json.dumps(dict(completeness=out, candles=diff, scores={k: v for k, v in scores.items() if v}), default=str))
'''


def compare(a):
    require_idle()
    script = ROOT / 'diagnostics' / '_compare_watermarks.py'
    script.write_text(COMPARE, encoding='utf-8')
    try:
        subprocess.run(compose('exec', '-T', 'spark', 'bash', 'scripts/spark_batch.sh', 'diagnostics/_compare_watermarks.py', a.a, a.b), check=True)
    finally:
        script.unlink()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest='action', required=True)
    r = sub.add_parser('live'); r.add_argument('--delay', required=True); r.add_argument('--seconds', type=int, default=2700)
    s = sub.add_parser('replay'); s.add_argument('--source', required=True); s.add_argument('--delay', required=True)
    s.add_argument('--max-offsets', type=int, default=3000)
    c = sub.add_parser('compare'); c.add_argument('--a', required=True); c.add_argument('--b', required=True)
    a = p.parse_args()
    return {'live': live, 'replay': replay, 'compare': compare}[a.action](a)


if __name__ == '__main__':
    sys.exit(main() or 0)
